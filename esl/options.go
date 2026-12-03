package esl

// CallOption customises placement for a single call.
//
// The option set is closed: build options with WithNode, WithRoute, WithKey and
// WithZone. The type is exported so method signatures can name it, not so
// callers can define their own.
type CallOption func(*callOptions)

// callOptions is the resolved set of placement hints.
type callOptions struct {
	node  string // pin to one node (no failover)
	route string // explicit route, overrides RouteRules
	key   string // HashKey input
	zone  string // informational only in v1.1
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
