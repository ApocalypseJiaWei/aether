package esl

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ApocalypseJiaWei/aether/transport"
)

// Node describes one FreeSWITCH node in a Cluster.
//
// Addr and Password override the same fields in Pool, so the common case is to
// set only Name/Addr/Password and let Pool keep its defaults.
type Node struct {
	Name     string     // required, unique
	Addr     string     // required, host:port
	Password string     // required
	Zone     string     // optional, attached to logs and stats (no routing semantics in v1.1)
	Routes   []string   // trunks this node has; empty means "unrestricted"
	Pool     PoolConfig // per-node pool settings

	// Weight biases placement. Default 1; values <= 0 are treated as 1.
	//
	// It affects RoundRobin (smooth weighted round robin: heavy nodes get
	// proportionally more calls without bursts) and LeastActive (a heavier node
	// looks idle at the same call count). Priority and HashKey ignore it —
	// weighting a hash would remap keys and move live sessions.
	Weight int
}

// ClusterConfig configures a multi-node Cluster.
type ClusterConfig struct {
	Nodes          []Node        // required, at least one
	Policy         Policy        // default RoundRobin
	MaxAttempts    int           // node switches per call, default 2
	UnhealthyAfter int           // consecutive failed health checks before a node is pulled, default 2
	HealthInterval time.Duration // health check period, default 5s
	// DisableHealthCheck turns off the periodic loop entirely: placement then
	// relies on Pool's own reconnect state. Useful for tests and for callers who
	// want to drive health themselves.
	DisableHealthCheck bool
	RouteRules         []RouteRule // destination prefix -> route (used by Originate)
	Logger             Logger      // optional

	// Events, when non-empty, makes the cluster open one dedicated observer
	// connection per node and stream every event it sees, tagged with the node
	// name. Empty (the default) costs no extra connection.
	Events []string

	// EventBuffer is the buffer of the aggregated stream. Default 1024.
	EventBuffer int

	// OnNodeDown is called with the UUIDs that were in flight on a node when it
	// was demoted. It runs on the health-check goroutine and must not block.
	OnNodeDown func(node string, lostUUIDs []string)
}

const (
	defaultClusterAttempts  = 2
	defaultUnhealthyAfter   = 2
	defaultHealthInterval   = 5 * time.Second
	routeProbeTimeout       = 5 * time.Second
	clusterShutdownDrainCap = 30 * time.Second
)

// nodePool is the part of *Pool a Cluster needs. It exists so placement,
// failover and statistics can be tested without a FreeSWITCH instance.
type nodePool interface {
	NewCall(ctx context.Context) (*Call, error)
	WaitReady(ctx context.Context) error
	Ready() bool
	Stats() PoolStats
	Close() error
	Shutdown(ctx context.Context) error
}

// clusterNode is one node's runtime state.
type clusterNode struct {
	cfg  Node
	pool nodePool

	// unhealthy counts consecutive failed health checks; available is false once
	// it reaches UnhealthyAfter. Both are guarded by Cluster.mu.
	unhealthy int
	available bool
	// draining nodes stay healthy but take no new calls: rolling upgrade
	// (drain → upgrade the switch → undrain). Guarded by Cluster.mu.
	draining bool

	placements atomic.Int64

	// inflight is the cluster's own accounting: node -> call UUIDs it handed
	// out. Only calls created through Cluster are tracked; calls that arrive
	// from outside (inbound through Kamailio) are not visible here.
	inflight map[string]map[string]struct{}
	// lost holds UUIDs that were in flight on a node when it was demoted, per
	// node, until AckLost is called.
	lost map[string][]string

	// observedRoutes is what the switch reported, vs cfg.Routes (declared).
	// A mismatch is a warning, never a routing input.
	observedRoutes []string
}

// routeState is the mutable per-node route information.
type routeState struct {
	declared []string
	observed []string // nil until a probe succeeds
	mismatch bool
}

// Cluster manages several FreeSWITCH nodes and places calls across them.
//
// The zero value is not usable; use NewCluster.
type Cluster struct {
	cfg   ClusterConfig
	nodes []*clusterNode
	log   Logger

	// 集群级事件流（G1）：每个节点一条观察连接，事件打上节点名后汇聚。
	// Events 未配置时 fanout/observers 均为 nil，零开销。
	fanout    *eventFanout
	observers []*observer
	eventCh   chan NodeEvent

	// 在途通话记账（G3）：node -> uuid 集合；节点判死时整体移到 lost。
	inflight map[string]map[string]struct{}
	lost     map[string][]string

	cursor atomic.Uint64

	mu        sync.RWMutex
	closed    bool
	routes    map[string]*routeState
	failover  atomic.Int64
	routeMM   atomic.Int64
	uncertain atomic.Int64

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// newPool is a seam for tests; production uses NewPool.
	newPool func(ctx context.Context, cfg PoolConfig) (nodePool, error)
}

// NewCluster creates a Cluster and starts connecting every node in the
// background. Like Pool, it does not fail when FreeSWITCH is unreachable.
func NewCluster(ctx context.Context, cfg ClusterConfig) (*Cluster, error) {
	return newCluster(ctx, cfg, func(ctx context.Context, c PoolConfig) (nodePool, error) {
		return NewPool(ctx, c)
	})
}

// newCluster is the internal constructor with an injectable pool factory.
func newCluster(ctx context.Context, cfg ClusterConfig, newPool func(context.Context, PoolConfig) (nodePool, error)) (*Cluster, error) {
	if len(cfg.Nodes) == 0 {
		return nil, errNoNodes
	}
	if cfg.Policy == "" {
		cfg.Policy = RoundRobin
	}
	if !cfg.Policy.valid() {
		return nil, fmt.Errorf("esl: unknown policy %q", cfg.Policy)
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = defaultClusterAttempts
	}
	if cfg.UnhealthyAfter <= 0 {
		cfg.UnhealthyAfter = defaultUnhealthyAfter
	}
	if cfg.HealthInterval == 0 {
		cfg.HealthInterval = defaultHealthInterval
	}

	seen := make(map[string]bool, len(cfg.Nodes))
	for i := range cfg.Nodes {
		n := &cfg.Nodes[i]
		if n.Name == "" {
			return nil, errors.New("esl: cluster node requires a Name")
		}
		if seen[n.Name] {
			return nil, fmt.Errorf("esl: duplicate cluster node %q", n.Name)
		}
		seen[n.Name] = true
		if n.Addr == "" {
			return nil, fmt.Errorf("esl: cluster node %q requires an Addr", n.Name)
		}
	}

	cctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	c := &Cluster{
		cfg:     cfg,
		log:     cfg.Logger,
		routes:  make(map[string]*routeState, len(cfg.Nodes)),
		ctx:     cctx,
		cancel:  cancel,
		newPool: newPool,
	}
	for i := range cfg.Nodes {
		n := cfg.Nodes[i]
		pc := n.Pool // 复制一份，避免调用方后续修改影响运行中的池
		pc.Addr = n.Addr
		pc.Password = n.Password
		if pc.Size == 0 {
			pc.Size = defaultPoolSize
		}
		if pc.MaxCallsPerConn == 0 {
			pc.MaxCallsPerConn = defaultMaxCallsPerConn
		}
		if pc.Logger == nil {
			pc.Logger = cfg.Logger
		}
		pool, err := c.newPool(cctx, pc)
		if err != nil {
			c.closeNodes()
			cancel()
			return nil, fmt.Errorf("esl: node %q: %w", n.Name, err)
		}
		c.nodes = append(c.nodes, &clusterNode{cfg: n, pool: pool, available: true})
		c.routes[n.Name] = &routeState{declared: append([]string(nil), n.Routes...)}
	}

	if !cfg.DisableHealthCheck {
		c.wg.Add(1)
		go c.healthLoop()
	}
	c.startObservers()
	return c, nil
}

// Nodes returns the configured node names in declaration order.
func (c *Cluster) Nodes() []string {
	out := make([]string, 0, len(c.nodes))
	for _, n := range c.nodes {
		out = append(out, n.cfg.Name)
	}
	return out
}

// WaitReady blocks until at least one node is ready to accept calls, or ctx is
// done.
func (c *Cluster) WaitReady(ctx context.Context) error {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		if c.Ready() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.ctx.Done():
			return ErrPoolClosed
		case <-ticker.C:
		}
	}
}

// Ready reports whether at least one node can accept a call right now.
//
// Draining nodes count as healthy but not ready: a cluster where every node is
// drained answers false here, which is what a dashboard should show during a
// maintenance window (switches up, but no traffic wanted). Use Healthy when you
// need "the switches are alive" regardless of draining.
func (c *Cluster) Ready() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return false
	}
	for _, n := range c.nodes {
		if n.available && !n.draining && n.pool.Ready() {
			return true
		}
	}
	return false
}

// Healthy reports whether at least one node is healthy, ignoring draining.
//
// Healthy() && !Ready() is the maintenance-window signature: everything is up,
// nothing is being placed.
func (c *Cluster) Healthy() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return false
	}
	for _, n := range c.nodes {
		if n.available && n.pool.Ready() {
			return true
		}
	}
	return false
}

// NewCall places a call on a node and returns it together with the node name.
//
// Placement uses the configured Policy. Routes are taken from WithRoute (there
// is no destination to match RouteRules against yet); Originate resolves rules
// from the destination.
//
// Switching nodes is only safe before any command reaches FreeSWITCH, so this
// method retries a different node when acquisition itself fails
// (ErrPoolFull / ErrUnavailable). It never retries after a Call is handed out.
func (c *Cluster) NewCall(ctx context.Context, opts ...CallOption) (*Call, string, error) {
	o := applyCallOptions(opts)
	return c.newCall(ctx, o)
}

func (c *Cluster) newCall(ctx context.Context, o callOptions) (*Call, string, error) {
	if err := c.closedErr(); err != nil {
		return nil, "", err
	}

	tried := make(map[string]bool, len(c.nodes))
	var lastErr error
	for attempt := 0; attempt < c.cfg.MaxAttempts; attempt++ {
		r := c.acquireOnce(ctx, o, tried)
		if r.err == nil {
			return r.call, r.node.cfg.Name, nil
		}
		if r.node == nil {
			// 选路阶段就失败了：换节点也选不出来，除非之前有过真实错误
			if lastErr != nil {
				return nil, "", lastErr
			}
			return nil, "", r.err
		}
		// 指定节点失败，或错误不属于"命令未发出"：不切换
		if o.node != "" || !isPlacementRetryable(r.err) {
			return nil, "", r.err
		}
		lastErr = r.err
	}
	// 同 Originate：循环内每次失败都会设置 lastErr
	return nil, "", lastErr
}

// acquireResult is the outcome of one placement attempt.
type acquireResult struct {
	call *Call
	node *clusterNode
	err  error
}

// acquireOnce picks a node and acquires a Call from it. On failure it marks the
// node as tried so the caller's next attempt cannot pick it again; the caller
// decides whether to retry at all.
func (c *Cluster) acquireOnce(ctx context.Context, o callOptions, tried map[string]bool) acquireResult {
	_, node, err := c.pick(o, tried)
	if err != nil {
		return acquireResult{err: err}
	}
	call, err := node.pool.NewCall(ctx)
	if err != nil {
		tried[node.cfg.Name] = true
		// 只有"允许切换"时才算一次 failover：指定节点失败不切换，也不该计数
		if o.node == "" && isPlacementRetryable(err) {
			c.failover.Add(1)
			c.logf("cluster: node=%s acquire failed (%v), trying another node", node.cfg.Name, err)
		}
		return acquireResult{node: node, err: err}
	}
	node.placements.Add(1)
	c.trackNewCall(node, call)
	return acquireResult{call: call, node: node}
}

// trackNewCall attaches the cluster's accounting hooks to a freshly acquired
// call: the UUID is recorded when the call binds one, and released on Close.
func (c *Cluster) trackNewCall(node *clusterNode, call *Call) {
	var mu sync.Mutex
	var uuid string

	call.onBind = func(u string) {
		mu.Lock()
		uuid = u
		mu.Unlock()
		c.trackCall(node.cfg.Name, u)
	}
	call.onClose = func() {
		mu.Lock()
		u := uuid
		mu.Unlock()
		if u != "" {
			c.untrackCall(node.cfg.Name, u)
		}
	}
}

// closedErr returns ErrPoolClosed when the cluster is closed.
func (c *Cluster) closedErr() error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return ErrPoolClosed
	}
	return nil
}

// isPlacementRetryable reports whether an acquisition error happened before any
// command reached FreeSWITCH (and therefore may be retried on another node).
func isPlacementRetryable(err error) bool {
	return errors.Is(err, ErrPoolFull) || errors.Is(err, ErrUnavailable)
}

// pick selects a node using the configured policy, honouring the route filter
// and skipping nodes already tried for this call.
func (c *Cluster) pick(o callOptions, tried map[string]bool) (int, *clusterNode, error) {
	c.mu.RLock()
	views := make([]nodeView, len(c.nodes))
	for i, n := range c.nodes {
		st := n.pool.Stats()
		views[i] = nodeView{
			name:   n.cfg.Name,
			routes: c.routesOfLocked(n.cfg.Name),
			// 必须同时看池的实时就绪状态：available 只在健康巡检时更新，
			// 巡检间隔内节点可能已经掉线，只看它会派单给死节点。
			healthy:  n.available && n.pool.Ready(),
			draining: n.draining,
			// ready = 可接单：健康、未排水、且本轮没试过
			ready:     n.available && n.pool.Ready() && !n.draining && !tried[n.cfg.Name],
			active:    st.CallsActive,
			cap:       st.MaxCalls,
			weight:    n.cfg.Weight,
			fsVersion: st.FSVersion,
		}
	}
	c.mu.RUnlock()

	if o.node != "" {
		found := false
		for i := range views {
			if views[i].name == o.node {
				found = true
				continue
			}
			views[i].ready = false // 指定节点时不考虑其它节点
		}
		if !found {
			return -1, nil, fmt.Errorf("esl: unknown cluster node %q", o.node)
		}
	}

	idx, cursor, err := choosePlacementVersion(c.cfg.Policy, views, o.route, o.key, o.minFSVersion, c.cursor.Load())
	if err != nil {
		return -1, nil, err
	}
	c.cursor.Store(cursor)
	return idx, c.nodes[idx], nil
}

// routesOfLocked merges declared routes with probe results. Declared routes win
// for routing; observed routes only feed the mismatch counter.
func (c *Cluster) routesOfLocked(name string) []string {
	if rs, ok := c.routes[name]; ok {
		return rs.declared
	}
	return nil
}

// NodeInfo is a per-node snapshot, including the FreeSWITCH version the node
// reports. Useful to verify a rolling upgrade finished (all nodes on the new
// build) before switching traffic back.
type NodeInfo struct {
	Name      string
	FSVersion string // short version ("1.12.0"); empty when the probe failed
	Ready     bool
	Draining  bool
	Active    int64
	Routes    []string
}

// NodesInfo returns a snapshot per configured node, in declaration order.
func (c *Cluster) NodesInfo() []NodeInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()

	out := make([]NodeInfo, 0, len(c.nodes))
	for _, n := range c.nodes {
		st := n.pool.Stats()
		out = append(out, NodeInfo{
			Name:      n.cfg.Name,
			FSVersion: st.FSVersion,
			Ready:     n.available && n.pool.Ready(),
			Draining:  n.draining,
			Active:    st.CallsActive,
			Routes:    append([]string(nil), n.cfg.Routes...),
		})
	}
	return out
}

// Drain marks a node as draining (true) or puts it back in rotation (false).
//
// Draining keeps the node connected and its health checks running, but no new
// calls are placed on it — in-flight calls finish normally. That is the safe way
// to upgrade a switch inside a live cluster:
//
//	cluster.Drain("fs-a", true)
//	// upgrade fs-a, wait for it to come back
//	cluster.Drain("fs-a", false)   // only after NodesInfo shows the new version
func (c *Cluster) Drain(name string, draining bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, n := range c.nodes {
		if n.cfg.Name == name {
			n.draining = draining
			c.logf("esl: node %s draining=%v", name, draining)
			return nil
		}
	}
	return fmt.Errorf("esl: unknown node %q", name)
}

// healthLoop periodically demotes nodes that stop being ready.
func (c *Cluster) healthLoop() {
	defer c.wg.Done()
	ticker := time.NewTicker(c.cfg.HealthInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			c.checkHealth()
		}
	}
}

// checkHealth runs one health pass. Exported only for tests via the same
// package; it is safe to call concurrently with placement.
func (c *Cluster) checkHealth() {
	c.mu.Lock()
	var demoted []string
	for _, n := range c.nodes {
		if n.pool.Ready() {
			if !n.available {
				c.logf("cluster: node=%s recovered", n.cfg.Name)
			}
			n.available = true
			n.unhealthy = 0
			continue
		}
		n.unhealthy++
		if n.unhealthy >= c.cfg.UnhealthyAfter && n.available {
			n.available = false
			c.logf("cluster: node=%s unhealthy (%d consecutive checks), pulled from rotation",
				n.cfg.Name, n.unhealthy)
			// 该节点上的在途通话随交换机一起没了：记为 lost 并通知
			demoted = append(demoted, n.cfg.Name)
		}
	}
	c.mu.Unlock()

	// markNodeDown 自己会加锁，必须在解锁之后调用
	for _, name := range demoted {
		c.markNodeDown(name)
	}
}

// RefreshRoutes probes every node for the gateways it actually has and compares
// them with the declared Routes. Mismatches are reported through Stats and the
// logger; they never change routing, because routing on a stale, text-parsed
// inventory is worse than routing on an operator's declaration.
func (c *Cluster) RefreshRoutes(ctx context.Context) error {
	var firstErr error
	for _, n := range c.nodes {
		observed, err := c.probeRoutes(ctx, n)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("esl: node %q: %w", n.cfg.Name, err)
			}
			continue
		}
		c.mu.Lock()
		rs := c.routes[n.cfg.Name]
		if rs != nil {
			rs.observed = observed
			if len(rs.declared) > 0 {
				rs.mismatch = !sameStrings(rs.declared, observed)
				if rs.mismatch {
					c.routeMM.Add(1)
					c.logf("cluster: node=%s route mismatch declared=%v actual=%v",
						n.cfg.Name, rs.declared, observed)
				}
			}
		}
		c.mu.Unlock()
	}
	return firstErr
}

// probeRoutes asks FreeSWITCH for its gateways and returns their names.
func (c *Cluster) probeRoutes(ctx context.Context, n *clusterNode) ([]string, error) {
	pctx, cancel := context.WithTimeout(ctx, routeProbeTimeout)
	defer cancel()

	call, err := n.pool.NewCall(pctx)
	if err != nil {
		return nil, err
	}
	defer call.Close()

	out, err := call.API(pctx, "sofia status")
	if err != nil {
		return nil, err
	}
	return parseGateways(out), nil
}

// parseGateways extracts gateway names from `api sofia status` output.
//
// The output is a text table; columns are Name / Type / Data / State. Gateways
// are the rows whose Type is "gateway". Parsing is deliberately tolerant: any
// line that does not have at least four columns is skipped.
func parseGateways(out string) []string {
	var names []string
	sc := bufio.NewScanner(strings.NewReader(out))
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 4 || fields[1] != "gateway" {
			continue
		}
		names = append(names, fields[0])
	}
	sort.Strings(names)
	return names
}

// sameStrings compares two sorted-ish string sets order-insensitively.
func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	as := append([]string(nil), a...)
	bs := append([]string(nil), b...)
	sort.Strings(as)
	sort.Strings(bs)
	for i := range as {
		if as[i] != bs[i] {
			return false
		}
	}
	return true
}

// Close closes every node immediately.
func (c *Cluster) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrPoolClosed
	}
	c.closed = true
	c.mu.Unlock()

	c.cancel()
	c.wg.Wait() // 观察者与健康巡检都在这里退出
	c.closeObservers()
	return c.closeNodes()
}

// Shutdown closes every node gracefully, waiting for in-flight calls.
func (c *Cluster) Shutdown(ctx context.Context) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrPoolClosed
	}
	c.closed = true
	c.mu.Unlock()

	c.cancel()
	c.wg.Wait()
	c.closeObservers()

	var firstErr error
	for _, n := range c.nodes {
		if err := n.pool.Shutdown(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (c *Cluster) closeNodes() error {
	var firstErr error
	for _, n := range c.nodes {
		if err := n.pool.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (c *Cluster) logf(format string, args ...any) {
	if c.log != nil {
		c.log.Printf(format, args...)
	}
}

// ClusterStats is a snapshot of cluster-wide state.
type ClusterStats struct {
	Ready       bool
	TotalNodes  int
	ReadyNodes  int
	CallsActive int64
	Capacity    int
	Placements  map[string]int64
	Failovers   int64
	// UncertainCalls counts originates whose outcome could not be confirmed.
	// A non-zero value is an alarm: check FreeSWITCH before retrying.
	UncertainCalls int64
	// RouteMismatches counts nodes whose declared routes differ from the last
	// successful probe. Treat a rising value as a configuration drift alarm.
	RouteMismatches int64
	Nodes           map[string]PoolStats
}

// Stats returns a cluster-wide snapshot. It is safe to call from any goroutine.
func (c *Cluster) Stats() ClusterStats {
	c.mu.RLock()
	defer c.mu.RUnlock()

	st := ClusterStats{
		TotalNodes:      len(c.nodes),
		Placements:      make(map[string]int64, len(c.nodes)),
		Nodes:           make(map[string]PoolStats, len(c.nodes)),
		Failovers:       c.failover.Load(),
		UncertainCalls:  c.uncertain.Load(),
		RouteMismatches: c.routeMM.Load(),
	}
	for _, n := range c.nodes {
		ps := n.pool.Stats()
		st.Nodes[n.cfg.Name] = ps
		st.CallsActive += ps.CallsActive
		st.Capacity += ps.MaxCalls
		st.Placements[n.cfg.Name] = n.placements.Load()
		if n.available && n.pool.Ready() {
			st.ReadyNodes++
		}
	}
	st.Ready = st.ReadyNodes > 0
	return st
}

// ─── 集群级事件流（G1）──────────────────────────────────────────────────────

// Events returns the aggregated, node-tagged event stream.
//
// It is non-nil only when ClusterConfig.Events is set; otherwise the channel is
// closed immediately, so `for ev := range cluster.Events()` is safe either way.
//
// Slow consumers lose events from this stream (two-class drop: DTMF and hangup
// survive, CHANNEL_STATE does not) but never delay a Call: call events travel on
// their own connection.
func (c *Cluster) Events() <-chan NodeEvent { return c.eventCh }

// EventDropped reports how many ordinary events the aggregate stream dropped
// because the consumer did not keep up, and how many critical ones were lost
// (the latter should stay zero).
func (c *Cluster) EventDropped() (normal, critical int64) {
	if c.fanout == nil {
		return 0, 0
	}
	return c.fanout.dropped.Load(), c.fanout.droppedCritical.Load()
}

// startObservers launches one observer connection per node when Events is set.
func (c *Cluster) startObservers() {
	if len(c.cfg.Events) == 0 {
		return
	}
	c.fanout = newEventFanout(c.cfg.EventBuffer)
	c.eventCh = c.fanout.out

	for _, n := range c.nodes {
		obs := &observer{
			node:     n.cfg.Name,
			addr:     n.cfg.Addr,
			password: n.cfg.Password,
			events:   c.cfg.Events,
			logf:     c.logf,
			push:     c.fanout.push,
		}
		c.observers = append(c.observers, obs)
		c.wg.Add(1)
		go func(o *observer) {
			defer c.wg.Done()
			o.run(c.ctx)
		}(obs)
	}
}

// closeObservers stops every observer and the aggregate stream.
func (c *Cluster) closeObservers() {
	if c.fanout == nil {
		return
	}
	c.fanout.close()
	close(c.eventCh)
}

// ObserversConnected reports how many node observers currently hold a
// subscription. Useful to verify the aggregate stream is actually live.
func (c *Cluster) ObserversConnected() int {
	n := 0
	for _, o := range c.observers {
		if o.Connected() {
			n++
		}
	}
	return n
}

// ─── 在途通话记账（G3）──────────────────────────────────────────────────────

// trackCall records a call the cluster just handed out.
func (c *Cluster) trackCall(node, uuid string) {
	if uuid == "" {
		return
	}
	c.mu.Lock()
	if c.inflight == nil {
		c.inflight = make(map[string]map[string]struct{})
	}
	set := c.inflight[node]
	if set == nil {
		set = make(map[string]struct{})
		c.inflight[node] = set
	}
	set[uuid] = struct{}{}
	c.mu.Unlock()
}

// untrackCall removes a finished call.
func (c *Cluster) untrackCall(node, uuid string) {
	c.mu.Lock()
	if set := c.inflight[node]; set != nil {
		delete(set, uuid)
		if len(set) == 0 {
			delete(c.inflight, node)
		}
	}
	c.mu.Unlock()
}

// CallsOn returns the UUIDs the cluster currently has in flight on a node.
//
// Only calls created through this Cluster are listed: calls that arrive from
// outside (inbound through Kamailio) are not part of this accounting.
func (c *Cluster) CallsOn(node string) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	set := c.inflight[node]
	out := make([]string, 0, len(set))
	for uuid := range set {
		out = append(out, uuid)
	}
	return out
}

// Inflight returns a snapshot of every node's in-flight UUIDs.
func (c *Cluster) Inflight() map[string][]string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string][]string, len(c.inflight))
	for node, set := range c.inflight {
		uuids := make([]string, 0, len(set))
		for uuid := range set {
			uuids = append(uuids, uuid)
		}
		out[node] = uuids
	}
	return out
}

// AckLost returns and clears the UUIDs recorded as lost on a node.
//
// Calls are marked lost when the node is demoted while they were in flight;
// FreeSWITCH does not migrate channels, so they are gone. Consume this to write
// failure records for them.
func (c *Cluster) AckLost(node string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	lost := c.lost[node]
	delete(c.lost, node)
	return lost
}

// markNodeDown moves a demoted node's in-flight calls into the lost set, calls
// OnNodeDown and emits a synthetic AETHER_NODE_DOWN event.
func (c *Cluster) markNodeDown(node string) {
	c.mu.Lock()
	lost := make([]string, 0, len(c.inflight[node]))
	for uuid := range c.inflight[node] {
		lost = append(lost, uuid)
	}
	delete(c.inflight, node)
	if len(lost) > 0 {
		if c.lost == nil {
			c.lost = make(map[string][]string)
		}
		c.lost[node] = append(c.lost[node], lost...)
	}
	hook := c.cfg.OnNodeDown
	c.mu.Unlock()

	if c.fanout != nil {
		ev := &Event{RawResponse: &transport.RawResponse{
			ContentType: "text/event-plain",
			Headers: map[string]string{
				"Event-Name":   EventNodeDown,
				"Node":         node,
				"Lost-Count":   strconv.Itoa(len(lost)),
				"Lost-UUIDs":   strings.Join(lost, ","),
				"Content-Type": "text/event-plain",
			},
		}}
		c.fanout.push(NodeEvent{Node: node, Event: ev})
	}
	if hook != nil && len(lost) > 0 {
		hook(node, lost)
	}
}

// WaitDrained blocks until the node has no in-flight calls in the cluster's own
// accounting, or ctx expires.
//
// Use it during maintenance: Drain(node, true), WaitDrained, then upgrade.
func (c *Cluster) WaitDrained(ctx context.Context, node string) error {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		if len(c.CallsOn(node)) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
