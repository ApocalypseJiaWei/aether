package esl

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// originateOutcome classifies a single originate attempt. The classification is
// the whole point of this file: it decides whether moving to another node is
// safe, and it is deliberately conservative — an unknown outcome is never
// retried, because a second originate may dial the customer twice.
type originateOutcome int

const (
	// originateOK: the switch accepted the call.
	originateOK originateOutcome = iota
	// originateRetrySafe: the command never reached FreeSWITCH (write failure,
	// closed connection), so another node can be tried.
	originateRetrySafe
	// originateTerminal: a definite business failure (-ERR, -USAGE, busy,
	// no answer). Another node would fail the same way.
	originateTerminal
	// originateUnknown: the command may have reached FreeSWITCH but no reply
	// arrived. Never retried.
	originateUnknown
)

// classifyOriginateErr maps an originate error to a retry decision.
func classifyOriginateErr(err error) originateOutcome {
	switch {
	case err == nil:
		return originateOK
	case errors.Is(err, ErrCallUncertain):
		return originateUnknown
	// 超时/取消只说明"没等到回复"，命令可能已经写出去了，无法确认是否已起呼
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return originateUnknown
	// 集群/连接已关闭属于终态，换节点没有意义
	case errors.Is(err, ErrPoolClosed):
		return originateTerminal
	// 写失败 / 连接断开：命令没有到达对端，换节点是安全的
	case isRetryableConnErr(err):
		return originateRetrySafe
	default:
		return originateTerminal
	}
}

// applyRoute turns a bare destination into a trunk-specific dial string.
//
// "13800138000" + route "trunk-a" -> "sofia/gateway/trunk-a/13800138000".
// A destination that already names an endpoint (user/1000, loopback/..., sip:...)
// is passed through untouched: it carries its own routing decision.
func applyRoute(destination, route string) string {
	if destination == "" || route == "" {
		return destination
	}
	// 已含 "/" 或 ":" 视为完整拨号串（user/1000、loopback/1234/public、sip:...）
	if strings.ContainsAny(destination, "/:") {
		return destination
	}
	return "sofia/gateway/" + route + "/" + destination
}

// Originate is the business entry point: it resolves the route from the
// destination, places the call on a node, and reports which node served it.
//
// Route resolution order: explicit request option > ClusterConfig.RouteRules
// (longest prefix) > no route (destination used as-is).
//
// Node switching happens only when the previous attempt provably did not reach
// FreeSWITCH. An unconfirmed attempt returns ErrCallUncertain and is never
// retried; see classifyOriginateErr.
func (c *Cluster) Originate(ctx context.Context, req OriginateRequest, opts ...CallOption) (*Call, string, error) {
	if err := c.closedErr(); err != nil {
		return nil, "", err
	}

	o := applyCallOptions(opts)
	if o.route == "" {
		o.route = resolveRoute(c.cfg.RouteRules, req.Destination)
	}
	req.Destination = applyRoute(req.Destination, o.route)

	tried := make(map[string]bool, len(c.nodes))
	var lastErr error
	for attempt := 0; attempt < c.cfg.MaxAttempts; attempt++ {
		r := c.acquireOnce(ctx, o, tried)
		if r.node == nil {
			if lastErr != nil {
				return nil, "", lastErr
			}
			return nil, "", r.err
		}
		if r.err != nil {
			if o.node != "" || !isPlacementRetryable(r.err) {
				return nil, "", r.err
			}
			lastErr = r.err
			continue
		}

		err := r.call.Originate(ctx, req)
		switch classifyOriginateErr(err) {
		case originateOK:
			return r.call, r.node.cfg.Name, nil

		case originateRetrySafe:
			r.call.Close()
			if o.node != "" {
				// 指定节点就是要这台，失败即失败
				return nil, "", err
			}
			tried[r.node.cfg.Name] = true
			c.failover.Add(1)
			c.logf("cluster: node=%s originate failed before reaching FreeSWITCH (%v), trying another node",
				r.node.cfg.Name, err)
			lastErr = err
			continue

		case originateUnknown:
			r.call.Close()
			c.uncertain.Add(1)
			c.logf("cluster: node=%s originate outcome unknown (%v); not retrying to avoid a double dial",
				r.node.cfg.Name, err)
			return nil, "", fmt.Errorf("%w: %v", ErrCallUncertain, err)

		default: // originateTerminal
			r.call.Close()
			return nil, "", err
		}
	}

	// 走到这里说明每次尝试都失败，且每次失败都设置了 lastErr
	// （MaxAttempts ≥ 1 由 NewCluster 保证，见 defaultClusterAttempts）。
	return nil, "", lastErr
}

// RouteGateway builds a trunk dial string, e.g. "sofia/gateway/trunk-a/138...".
func RouteGateway(route, destination string) string {
	return "sofia/gateway/" + route + "/" + destination
}

// RouteUser builds a registered-user dial string, e.g. "user/1001".
func RouteUser(extension string) string { return "user/" + extension }

// RouteLoopback sends the destination back through the dialplan so the switch
// decides the route: "loopback/<destination>/<context>".
func RouteLoopback(destination, dialplanContext string) string {
	if dialplanContext == "" {
		return "loopback/" + destination
	}
	return "loopback/" + destination + "/" + dialplanContext
}
