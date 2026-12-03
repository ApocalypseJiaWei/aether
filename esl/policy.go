package esl

import (
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
)

// Policy selects which FreeSWITCH node a call is placed on.
//
// Policies only look at data handed to them (node readiness, capacity, routes
// and the round-robin cursor); they never perform I/O. This keeps placement
// latency independent of switch load — the reason routes are declared rather
// than queried per call.
type Policy string

const (
	// RoundRobin cycles through eligible nodes. It is the default: the most
	// predictable behaviour, which makes production incidents easier to read.
	RoundRobin Policy = "round_robin"

	// LeastActive picks the node with the lowest watermark
	// (CallsActive / Capacity), breaking ties by round-robin.
	LeastActive Policy = "least_active"

	// HashKey pins a key (tenant, agent, caller) to one node so its state stays
	// local. Placement is stable while the eligible node set is unchanged;
	// adding or removing a node remaps keys — documented, not accidental.
	HashKey Policy = "hash_key"

	// Priority follows the declared node order, taking the first eligible one.
	// It models an active/standby pair and fails back automatically when the
	// primary recovers.
	Priority Policy = "priority"
)

// valid reports whether p is one of the defined policies.
func (p Policy) valid() bool {
	switch p {
	case RoundRobin, LeastActive, HashKey, Priority:
		return true
	}
	return false
}

// RouteRule maps a destination prefix to a route name (a gateway or trunk the
// node is expected to have). The longest matching prefix wins.
//
// Rules keep routes out of business code: the application passes a number, the
// operator maintains the table.
type RouteRule struct {
	Prefix string // "138", "0086", "10086"
	Route  string // must match a name in Node.Routes
}

// resolveRoute returns the route for destination using longest-prefix match.
// An empty result means "no rule matched" and placement is not route-limited.
func resolveRoute(rules []RouteRule, destination string) string {
	bestPrefix, bestRoute := -1, ""
	for _, r := range rules {
		// 空前缀会匹配一切，属于配置错误：跳过而不是让它霸占所有号码
		if r.Prefix == "" || r.Route == "" {
			continue
		}
		if len(r.Prefix) <= bestPrefix || !strings.HasPrefix(destination, r.Prefix) {
			continue
		}
		bestPrefix, bestRoute = len(r.Prefix), r.Route
	}
	return bestRoute
}

// nodeView is one node's placement-relevant state, captured as a value so
// placement stays a pure function of its input.
type nodeView struct {
	name   string
	routes []string
	ready  bool
	active int64
	cap    int
}

// hasRoute reports whether the node can carry route. A node that declares no
// routes is unrestricted (design decision A): single-node deployments should
// not have to enumerate trunks.
func (n nodeView) hasRoute(route string) bool {
	if route == "" || len(n.routes) == 0 {
		return true
	}
	for _, r := range n.routes {
		if r == route {
			return true
		}
	}
	return false
}

// watermark is the node's load ratio in [0,1]. A zero capacity is treated as
// "no room", which can only happen with a misconfiguration.
func (n nodeView) watermark() float64 {
	if n.cap <= 0 {
		return 1
	}
	return float64(n.active) / float64(n.cap)
}

// choosePlacement selects a node. It is pure: the round-robin cursor comes in
// and the updated cursor goes out, so tests need no clock, network or locks.
//
// Returns the index into nodes, the new cursor, and an error:
//   - ErrRouteUnavailable when route was requested and no eligible node has it;
//   - ErrUnavailable when there are no eligible nodes at all.
func choosePlacement(p Policy, nodes []nodeView, route, key string, cursor uint64) (int, uint64, error) {
	eligible := make([]int, 0, len(nodes))
	for i, n := range nodes {
		if !n.ready || n.active >= int64(n.cap) {
			continue
		}
		if !n.hasRoute(route) {
			continue
		}
		eligible = append(eligible, i)
	}

	if len(eligible) == 0 {
		if route != "" {
			// 两种情况都返回 ErrRouteUnavailable（调用方处理方式相同：这条路由
			// 现在走不了），但用不同的说明区分配置错误与故障
			if !anyNodeHasRoute(nodes, route) {
				return -1, cursor, fmt.Errorf("%w (no node declares it)", ErrRouteUnavailable)
			}
			return -1, cursor, fmt.Errorf("%w (nodes with it are unavailable)", ErrRouteUnavailable)
		}
		return -1, cursor, ErrUnavailable
	}

	next := cursor + 1 // 仅 RoundRobin 系策略推进游标

	switch p {
	case LeastActive:
		best := eligible[0]
		bestW := nodes[best].watermark()
		for _, idx := range eligible[1:] {
			w := nodes[idx].watermark()
			// 平手时按轮询顺序，避免总压在同一节点
			if w < bestW || (w == bestW && circularLess(eligible, cursor, idx, best)) {
				best, bestW = idx, w
			}
		}
		return best, next, nil

	case HashKey:
		if key == "" {
			return eligible[cursor%uint64(len(eligible))], next, nil
		}
		h := fnv.New32a()
		_, _ = h.Write([]byte(key))
		return eligible[int(h.Sum32())%len(eligible)], next, nil

	case Priority:
		// eligible 保持声明顺序，取第一个即可
		return eligible[0], next, nil

	default: // RoundRobin
		return eligible[cursor%uint64(len(eligible))], next, nil
	}
}

// anyNodeHasRoute reports whether at least one node could serve route, even if
// it is currently down. It distinguishes "no node is configured for this trunk"
// (configuration error) from "the nodes that have it are unavailable" (outage).
func anyNodeHasRoute(nodes []nodeView, route string) bool {
	for _, n := range nodes {
		if n.hasRoute(route) {
			return true
		}
	}
	return false
}

// circularLess reports whether a is closer than b to the cursor in the
// round-robin order of eligible indices. Used only for tie-breaking.
func circularLess(eligible []int, cursor uint64, a, b int) bool {
	posA, posB := -1, -1
	for i, idx := range eligible {
		if idx == a {
			posA = i
		}
		if idx == b {
			posB = i
		}
	}
	if posA < 0 || posB < 0 {
		return false
	}
	start := int(cursor % uint64(len(eligible)))
	distA := (posA - start + len(eligible)) % len(eligible)
	distB := (posB - start + len(eligible)) % len(eligible)
	return distA < distB
}

// errNoNodes is returned by NewCluster when no node is configured.
var errNoNodes = errors.New("esl: cluster requires at least one node")
