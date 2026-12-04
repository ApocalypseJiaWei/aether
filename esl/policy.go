package esl

import (
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"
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
	name      string
	routes    []string
	ready     bool // 健康、未排水、且本轮未被尝试过（可接单）
	healthy   bool // 健康即可，排水中的节点也算健康
	draining  bool // 被运维刻意移出派单（滚动升级/维护）
	active    int64
	cap       int
	weight    int    // <=0 视为 1
	fsVersion string // 短版本号（"1.11.1"）；探测失败为空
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
	// 权重高的节点"看起来更闲"：同样 10 通电话，权重 2 的节点水位只有一半
	w := n.weight
	if w <= 0 {
		w = 1
	}
	return float64(n.active) / float64(n.cap) / float64(w)
}

// choosePlacement selects a node. It is pure: the round-robin cursor comes in
// and the updated cursor goes out, so tests need no clock, network or locks.
//
// Returns the index into nodes, the new cursor, and an error:
//   - ErrRouteUnavailable when route was requested and no eligible node has it;
//   - ErrUnavailable when there are no eligible nodes at all.
func choosePlacement(p Policy, nodes []nodeView, route, key string, cursor uint64) (int, uint64, error) {
	return choosePlacementVersion(p, nodes, route, key, "", cursor)
}

// choosePlacementVersion 在 choosePlacement 基础上增加了最低 FreeSWITCH 版本约束。
//
// 滚动升级场景：集群里新旧版本并存，某些呼叫（比如依赖新版本才有的能力）
// 必须只落在 >= minVersion 的节点上。版本未知的节点在设置约束时一律排除——
// 宁可少一个候选，也不要赌它支持新能力。
func choosePlacementVersion(p Policy, nodes []nodeView, route, key, minVersion string, cursor uint64) (int, uint64, error) {
	eligible := make([]int, 0, len(nodes))
	for i, n := range nodes {
		if !n.ready || n.active >= int64(n.cap) {
			continue
		}
		if !n.hasRoute(route) {
			continue
		}
		if minVersion != "" && compareFSVersion(n.fsVersion, minVersion) < 0 {
			continue
		}
		eligible = append(eligible, i)
	}

	if len(eligible) == 0 {
		if route != "" {
			// 三种情况对调用方的处理方式不同，错误要能区分：
			//   - 没有节点声明这条路由 → 配置错误
			//   - 有节点但都不可用 → 故障
			//   - 有节点但版本不够 → 滚动升级尚未完成
			if !anyNodeHasRoute(nodes, route) {
				return -1, cursor, fmt.Errorf("%w (no node declares it)", ErrRouteUnavailable)
			}
			// 排水优先于"不可用"：节点是健康的，只是被刻意移出派单。
			if allNodesDraining(nodes, route) {
				return -1, cursor, ErrAllNodesDraining
			}
			if minVersion != "" && !anyNodeHasVersion(nodes, route, minVersion) {
				return -1, cursor, fmt.Errorf("%w (need >= %s)", ErrVersionUnavailable, minVersion)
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
		// 全部权重为 1（默认）时保持 v1.3.3 的逐项序列：这是兼容性的硬要求。
		allOne := true
		for _, idx := range eligible {
			if nodes[idx].weight > 1 {
				allOne = false
				break
			}
		}
		if allOne {
			return eligible[cursor%uint64(len(eligible))], next, nil
		}
		return smoothWeighted(eligible, nodes, cursor), next, nil
	}
}

// smoothWeighted 是无状态的平滑加权轮询：
//
// 第 k 次选择时，取 score 最大的节点，score_i = ((k+1)*w_i) mod total。
// 相比"按权重展开成 [A,A,A,B]"的朴素做法，它把 A 均匀铺开，不会出现
// 连续三通都压在同一台。
func smoothWeighted(eligible []int, nodes []nodeView, cursor uint64) int {
	total := 0
	for _, idx := range eligible {
		w := nodes[idx].weight
		if w <= 0 {
			w = 1
		}
		total += w
	}
	if total <= 0 {
		return eligible[cursor%uint64(len(eligible))]
	}
	bestIdx := eligible[0]
	bestScore := -1
	for _, idx := range eligible {
		w := nodes[idx].weight
		if w <= 0 {
			w = 1
		}
		score := int((cursor + 1) * uint64(w) % uint64(total))
		if score > bestScore {
			bestScore = score
			bestIdx = idx
		}
	}
	return bestIdx
}

// allNodesDraining reports whether every healthy node carrying route is draining.
//
// This is the maintenance-window case (all nodes drained): the switches are up,
// so "unavailable" would be a misleading answer.
func allNodesDraining(nodes []nodeView, route string) bool {
	carrying := 0
	for _, n := range nodes {
		if !n.healthy || !n.hasRoute(route) {
			continue
		}
		carrying++
		if !n.draining {
			return false
		}
	}
	return carrying > 0
}

// anyNodeHasVersion reports whether any ready node carrying route also satisfies
// the version constraint. It separates "no such route" from "route exists but
// every node is too old".
func anyNodeHasVersion(nodes []nodeView, route, minVersion string) bool {
	for _, n := range nodes {
		if !n.healthy || !n.hasRoute(route) {
			continue
		}
		if compareFSVersion(n.fsVersion, minVersion) >= 0 {
			return true
		}
	}
	return false
}

// compareFSVersion compares two version strings ("1.11.1", "1.12",
// "1.11.1-release+git~..."). It returns -1/0/1. An unparsable side counts as
// older (-1), matching the "unknown version is excluded when a constraint is
// set" policy.
func compareFSVersion(a, b string) int {
	pa, okA := parseVersionParts(a)
	pb, okB := parseVersionParts(b)
	if !okA || !okB {
		return -1
	}
	for i := 0; i < 3; i++ {
		if pa[i] != pb[i] {
			if pa[i] < pb[i] {
				return -1
			}
			return 1
		}
	}
	return 0
}

// parseVersionParts extracts the leading numeric triple.
func parseVersionParts(v string) ([3]int, bool) {
	var out [3]int
	v = strings.TrimSpace(v)
	if v == "" {
		return out, false
	}
	// 去掉后缀（-release、+git~...），只保留数字与点
	for i, r := range v {
		if !(r >= '0' && r <= '9') && r != '.' {
			v = v[:i]
			break
		}
	}
	parts := strings.Split(v, ".")
	if len(parts) == 0 || parts[0] == "" {
		return out, false
	}
	for i := 0; i < 3 && i < len(parts); i++ {
		n, err := strconv.Atoi(parts[i])
		if err != nil {
			return out, false
		}
		out[i] = n
	}
	return out, true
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
