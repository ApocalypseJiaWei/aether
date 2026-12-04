package esl

// CallOption customises placement for a single call.
//
// The option set is closed: build options with WithNode, WithRoute, WithKey and
// WithZone. The type is exported so method signatures can name it, not so
// callers can define their own.
type CallOption func(*callOptions)

// callOptions is the resolved set of placement hints.
type callOptions struct {
	node         string // pin to one node (no failover)
	route        string // explicit route, overrides RouteRules
	key          string // HashKey input
	zone         string // informational only in v1.1
	minFSVersion string // require a node at or above this FreeSWITCH version
}

// WithNode pins the call to a node. If that node is unavailable the call fails
// with ErrUnavailable instead of silently moving to another node.
func WithNode(name string) CallOption {
	return func(o *callOptions) { o.node = name }
}

// WithKey supplies the HashKey input (tenant, agent, caller). An empty key falls
// back to round-robin placement.
func WithKey(key string) CallOption {
	return func(o *callOptions) { o.key = key }
}

// WithRoute forces a route, bypassing RouteRules. Use it for the cases a prefix
// table cannot express; a failure is a failure, not a reason to try another
// trunk.
func WithRoute(name string) CallOption {
	return func(o *callOptions) { o.route = name }
}

// WithZone annotates the call with a zone for logs and metrics. v1.1 does not
// use it for routing.
func WithZone(zone string) CallOption {
	return func(o *callOptions) { o.zone = zone }
}

// WithMinFSVersion requires a node whose FreeSWITCH version is at least v
// ("1.12", "1.12.0"). Nodes with an unknown version are excluded.
//
// Rolling upgrade: while some nodes still run the old build, calls that depend
// on new behaviour can be pinned to the upgraded ones until every node is
// replaced. If no node satisfies the constraint the call fails with
// ErrVersionUnavailable instead of silently landing on an old node.
func WithMinFSVersion(v string) CallOption {
	return func(o *callOptions) { o.minFSVersion = v }
}

// applyCallOptions folds the options into a value.
func applyCallOptions(opts []CallOption) callOptions {
	var o callOptions
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	return o
}
