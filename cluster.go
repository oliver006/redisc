package redisc

import (
	"context"
	"errors"
	"math/rand"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/oliver006/redigo/redis"
)

// HashSlots is the number of slots supported by redis cluster.
const HashSlots = 16384

// BgErrorSrc identifies the origin of a background error as reported by calls
// to Cluster.BgError, when set.
type BgErrorSrc uint

// List of possible BgErrorSrc values.
const (
	// ClusterRefresh indicates the error comes from a background refresh of
	// cluster slots mapping, e.g. following reception of a MOVED error.
	ClusterRefresh BgErrorSrc = iota
	// RetryCloseConn indicates the error comes from the call to Close for a
	// previous connection, before retrying a command with a new one.
	RetryCloseConn
)

// A Cluster manages a redis cluster. If the CreatePool field is not nil, a
// redis.Pool is used for each node in the cluster to get connections via Get.
// If it is nil or if Dial is called, redis.Dial is used to get the connection.
//
// All fields must be set prior to using the Cluster value, and must not be
// changed afterwards, as that could be a data race.
type Cluster struct {
	// StartupNodes is the list of initial nodes that make up the cluster. The
	// values are expected as "address:port" (e.g.: "127.0.0.1:6379").
	StartupNodes []string

	// AllowNode optionally restricts addresses learned from CLUSTER SLOTS,
	// MOVED and ASK. It receives a host:port and must be safe for concurrent
	// use. StartupNodes are trusted. By default any valid address is allowed.
	AllowNode func(address string) bool

	// DialOptions is the list of options to set on each new connection.
	DialOptions []redis.DialOption

	// CreatePool is the function to call to create a redis.Pool for the
	// specified TCP address, using the provided options as set in DialOptions.
	// If this field is not nil, a redis.Pool is created for each node in the
	// cluster and the pool is used to manage the connections returned by Get.
	// Replica reads use a separate pool with the same dial and borrow hooks
	// and limits. Stats aggregates both pools for an address.
	// For discovery, replica setup and retries, pool dialers must expose
	// redis.ConnWithContext or redis.ConnWithTimeout. Timeout-only wrappers
	// must configure dial and write deadlines separately.
	CreatePool func(address string, options ...redis.DialOption) (*redis.Pool, error)

	// PoolWaitTime is the time to wait when getting a connection from a pool
	// configured with MaxActive > 0 and Wait set to true, and MaxActive
	// connections are already in use.
	//
	// If <= 0 (or with Go < 1.7), there is no wait timeout, it will wait
	// indefinitely if Pool.Wait is true.
	PoolWaitTime time.Duration

	// RefreshTimeout bounds discovery per node, including pool waits.
	// Nonpositive values use five seconds. Custom pool dial and health
	// checks should honor context deadlines or set their own timeouts.
	RefreshTimeout time.Duration

	// BgError is an optional function to call when a background error occurs
	// that would otherwise go unnoticed. The source of the error is indicated
	// by the parameter of type BgErrorSrc, see the list of BgErrorSrc values
	// for possible error sources. The function may be called in a distinct
	// goroutine, it should not access shared values that are not meant to be
	// used concurrently.
	BgError func(BgErrorSrc, error)

	// LayoutRefresh is an optional function that is called each time a cluster
	// refresh is successfully executed, either by an explicit call to
	// Cluster.Refresh or e.g.  as required following a MOVED error. Note that
	// even though it is unlikely, the old and new mappings could be identical.
	// The function may be called in a separate goroutine, it should not access
	// shared values that are not meant to be used concurrently.
	LayoutRefresh func(oldLayout, newLayout [HashSlots][]string)

	refreshMu     sync.Mutex             // serialize discovery through publication, never callbacks
	mu            sync.RWMutex           // protects following fields
	err           error                  // closed cluster error
	readPools     map[string]*redis.Pool // isolated replica sessions
	pools         map[string]*redis.Pool // created pools per node address
	masters       map[string]bool        // set of known active master nodes addresses, kept up-to-date
	replicas      map[string]bool        // set of known active replica nodes addresses, kept up-to-date
	mapping       [HashSlots][]string    // hash slot number to master and replica(s) addresses, master is always at [0]
	moved         map[int]string         // redirects that triggered or arrived during discovery
	refreshFailed bool
	refreshing    bool // indicates if there's a refresh in progress
}

// Refresh updates the cluster's internal mapping of hash slots to redis node.
// It calls CLUSTER SLOTS on each known node until one of them succeeds.
//
// It should typically be called after creating the Cluster and before using
// it. The cluster automatically keeps its mapping up-to-date afterwards, based
// on the redis commands' MOVED responses.
func (c *Cluster) Refresh() error {
	return c.refresh(false)
}

func (c *Cluster) refresh(bg bool) error {
	c.refreshMu.Lock()
	c.mu.Lock()
	err := c.err
	c.refreshing = err == nil
	c.mu.Unlock()
	var m *clusterLayout
	if err == nil {
		m, err = c.discover()
	}

	c.mu.Lock()
	if c.err != nil {
		err = c.err
	}
	c.refreshing, c.refreshFailed = false, err != nil
	if err != nil {
		c.moved = nil
		c.mu.Unlock()
		c.refreshMu.Unlock()
		if bg && c.BgError != nil {
			c.BgError(ClusterRefresh, err)
		}
		return err
	}

	// A MOVED can arrive after the server generated its reply.
	// Keep replicas when both sources agree on the owner.
	for slot, addr := range c.moved {
		if route := m.mapping[slot]; len(route) == 0 || route[0] != addr {
			m.mapping[slot] = []string{addr}
			m.masters[addr] = true
			delete(m.replicas, addr)
		}
	}
	c.moved = nil
	old := c.mapping
	c.mapping, c.masters, c.replicas = m.mapping, m.masters, m.replicas
	var retired []*redis.Pool
	for addr, pool := range c.pools {
		if !c.masters[addr] && !c.replicas[addr] {
			retired = append(retired, pool)
			delete(c.pools, addr)
		}
	}
	for addr, pool := range c.readPools {
		if !c.replicas[addr] {
			retired = append(retired, pool)
			delete(c.readPools, addr)
		}
	}
	c.mu.Unlock()
	c.refreshMu.Unlock()
	for _, pool := range retired {
		pool.Close()
	}
	if c.LayoutRefresh != nil {
		c.LayoutRefresh(copyLayout(old), copyLayout(m.mapping))
	}
	return nil
}

// Copy the addresses too. Ranges in the live map share their backing slices.
func copyLayout(layout [HashSlots][]string) [HashSlots][]string {
	for i, route := range layout {
		layout[i] = append([]string(nil), route...)
	}
	return layout
}

func (c *Cluster) discover() (*clusterLayout, error) {
	var errMsgs []string

	primaries, _ := c.getNodeAddrs(false)
	replicas, _ := c.getNodeAddrs(true)
	seen := make(map[string]bool)
	for _, addr := range append(append(primaries, replicas...), c.StartupNodes...) {
		if seen[addr] {
			continue
		}
		seen[addr] = true
		m, err := c.getClusterSlots(addr)
		if err != nil {
			errMsgs = append(errMsgs, err.Error())
			continue
		}

		return m, nil
	}
	return nil, errors.New("redisc: all nodes failed\n" + strings.Join(errMsgs, "\n"))
}

// needsRefresh handles automatic update of the mapping, either because no node
// was found for the slot, or because a MOVED error was received.
func (c *Cluster) needsRefresh(re *RedirError) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if re != nil {
		if c.err != nil {
			return
		}
		// update the mapping only if the address has changed, so that if a
		// READONLY replica read returns a MOVED to a master, it doesn't overwrite
		// that slot's replicas by setting just the master (i.e. this is not a
		// MOVED because the cluster is updating, it is a MOVED because the replica
		// cannot serve that key). Same goes for a request to a random connection
		// that gets a MOVED, should not overwrite the moved-to slot's
		// configuration if the master's address is the same.
		if current := c.mapping[re.NewSlot]; len(current) == 0 || current[0] != re.Addr {
			c.mapping[re.NewSlot] = []string{re.Addr}
			// The new primary may be the only reachable discovery source.
			c.initNodesLocked()
			c.masters[re.Addr] = true
			delete(c.replicas, re.Addr)
		} else if !c.refreshFailed && !c.refreshing {
			return
		}
		// The node answering discovery may still report the old owner.
		if c.moved == nil {
			c.moved = make(map[int]string)
		}
		c.moved[re.NewSlot] = re.Addr
	}
	if !c.refreshing {
		// refreshing is reset only once the goroutine has finished updating the
		// mapping, so a new refresh goroutine will only be started if none is
		// running.
		c.refreshing = true
		go c.refresh(true) //nolint:errcheck
	}
}

type clusterLayout struct {
	mapping           [HashSlots][]string
	masters, replicas map[string]bool
}

func (c *Cluster) getClusterSlots(addr string) (*clusterLayout, error) {
	timeout := c.RefreshTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	conn, err := c.getConnContext(ctx, addr, false, false)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	vals, err := redis.Values(doBounded(ctx, conn, "CLUSTER", "SLOTS"))
	if err != nil {
		return nil, err
	}
	if len(vals) == 0 {
		return nil, errors.New("redisc: empty CLUSTER SLOTS reply")
	}

	m := &clusterLayout{masters: make(map[string]bool), replicas: make(map[string]bool)}
	for _, val := range vals {
		slotRange, err := redis.Values(val, nil)
		if err != nil {
			return nil, err
		}
		// Scan leaves the destination unchanged for a null field.
		start, end := -1, -1
		nodes, err := redis.Scan(slotRange, &start, &end)
		if err != nil || start < 0 || start > end || end >= HashSlots || len(nodes) == 0 {
			return nil, errors.New("redisc: invalid slot range in CLUSTER SLOTS reply")
		}

		addrs := make([]string, 0, len(nodes))
		for i, node := range nodes {
			fields, err := redis.Values(node, nil)
			if err != nil {
				return nil, err
			}
			var host string
			var port int
			if _, err := redis.Scan(fields, &host, &port); err != nil {
				return nil, err
			}
			if host == "" {
				// A null or empty endpoint refers to the responding host.
				host, _, err = net.SplitHostPort(addr)
				if err != nil {
					return nil, err
				}
			}
			address, ok := nodeAddress(host, port)
			if !ok || (c.AllowNode != nil && !c.AllowNode(address)) {
				return nil, errors.New("redisc: invalid or disallowed node in CLUSTER SLOTS reply")
			}
			if i == 0 {
				m.masters[address] = true
			} else {
				m.replicas[address] = true
			}
			addrs = append(addrs, address)
		}
		for slot := start; slot <= end; slot++ {
			if m.mapping[slot] != nil {
				return nil, errors.New("redisc: overlapping ranges in CLUSTER SLOTS reply")
			}
			m.mapping[slot] = addrs
		}
	}
	return m, nil
}

func (c *Cluster) getConnForAddr(addr string, forceDial bool) (redis.Conn, error) {
	return c.getConnContext(context.Background(), addr, forceDial, false)
}

func (c *Cluster) getConnContext(ctx context.Context, addr string, forceDial, readOnly bool) (redis.Conn, error) {
	c.mu.Lock()

	if err := c.err; err != nil {
		c.mu.Unlock()
		return nil, err
	}
	if c.CreatePool == nil || forceDial {
		c.mu.Unlock()
		return redis.DialContext(ctx, "tcp", addr, c.DialOptions...)
	}

	p := c.pools[addr]
	if p == nil {
		c.mu.Unlock()
		pool, err := c.CreatePool(addr, c.DialOptions...)
		if err != nil {
			return nil, err
		}

		c.mu.Lock()
		if err := c.err; err != nil {
			c.mu.Unlock()
			pool.Close()
			return nil, err
		}
		// check again, concurrent request may have set the pool in the meantime
		if p = c.pools[addr]; p == nil {
			if c.pools == nil {
				c.pools = make(map[string]*redis.Pool, len(c.StartupNodes))
			}
			c.pools[addr] = pool
			p = pool
		} else if pool != p {
			// Don't assume CreatePool just returned the pool struct, it may have
			// used a connection or something - always match CreatePool with Close.
			// Do it in a defer to keep lock time short. Pool.Close always returns
			// nil.
			defer pool.Close()
		}
	}
	if readOnly {
		if c.readPools == nil {
			c.readPools = make(map[string]*redis.Pool)
		}
		if c.readPools[addr] == nil {
			c.readPools[addr] = replicaPool(p)
		}
		p = c.readPools[addr]
	}
	c.mu.Unlock()

	return c.getFromPool(ctx, p)
}

// Redigo discards a borrowed session after READONLY. Set the mode on
// the underlying connection before lending it out instead. Restore it
// on each borrow in case a previous user explicitly sent READWRITE.
func replicaPool(base *redis.Pool) *redis.Pool {
	return &redis.Pool{
		MaxActive: base.MaxActive, MaxIdle: base.MaxIdle, Wait: base.Wait,
		IdleTimeout: base.IdleTimeout, MaxConnLifetime: base.MaxConnLifetime,
		DialContext: func(ctx context.Context) (redis.Conn, error) {
			var conn redis.Conn
			var err error
			switch {
			case base.DialContext != nil:
				conn, err = base.DialContext(ctx)
			case base.Dial != nil:
				conn, err = base.Dial()
			default:
				return nil, errors.New("redisc: missing pool dialer")
			}
			if err == nil {
				err = enableReplica(ctx, conn)
			}
			// Pool.GetContext closes the connection on a dial error.
			return conn, err
		},
		TestOnBorrow: base.TestOnBorrow,
		TestOnBorrowContext: func(ctx context.Context, conn redis.Conn, last time.Time) error {
			if base.TestOnBorrowContext != nil {
				if err := base.TestOnBorrowContext(ctx, conn, last); err != nil {
					return err
				}
			}
			return enableReplica(ctx, conn)
		},
	}
}

func enableReplica(ctx context.Context, conn redis.Conn) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := doBounded(ctx, conn, "READONLY")
	return err
}

func (c *Cluster) getFromPool(ctx context.Context, p *redis.Pool) (redis.Conn, error) {
	if c.PoolWaitTime > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.PoolWaitTime)
		defer cancel()
	}
	return p.GetContext(ctx)
}

var errNoNodeForSlot = errors.New("redisc: no node for slot")

func (c *Cluster) getConnForSlot(slot int, forceDial, readOnly bool) (redis.Conn, string, error) {
	c.mu.Lock()
	addrs := c.mapping[slot]
	c.mu.Unlock()
	if len(addrs) == 0 {
		return nil, "", errNoNodeForSlot
	}

	// mapping slices are never altered, they are replaced when refreshing
	// or on a MOVED response, so it's non-racy to read them outside the lock.
	addr := addrs[0]
	if readOnly && len(addrs) > 1 {
		// get the address of a replica
		if len(addrs) == 2 {
			addr = addrs[1]
		} else {
			rnd.Lock()
			ix := rnd.Intn(len(addrs) - 1)
			rnd.Unlock()
			addr = addrs[ix+1] // +1 because 0 is the master
		}
	} else {
		readOnly = false
	}
	conn, err := c.getNodeConn(addr, forceDial, readOnly)
	return conn, addr, err
}

func (c *Cluster) getNodeConn(addr string, forceDial, readOnly bool) (redis.Conn, error) {
	if readOnly && !forceDial && c.CreatePool != nil {
		return c.getConnContext(context.Background(), addr, false, true)
	}
	conn, err := c.getConnForAddr(addr, forceDial)
	if err != nil || !readOnly {
		return conn, err
	}
	if err = enableReplica(context.Background(), conn); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

// a *rand.Rand is not safe for concurrent access
var rnd = struct {
	sync.Mutex
	*rand.Rand
}{Rand: rand.New(rand.NewSource(time.Now().UnixNano()))} //nolint:gosec

func (c *Cluster) getRandomConn(forceDial, readOnly bool) (redis.Conn, string, error) {
	addrs, replicas := c.getNodeAddrs(readOnly)
	rnd.Lock()
	perms := rnd.Perm(len(addrs))
	rnd.Unlock()

	var errMsgs []string //nolint:prealloc
	for _, ix := range perms {
		addr := addrs[ix]
		conn, err := c.getNodeConn(addr, forceDial, replicas)
		if err == nil {
			return conn, addr, nil
		}
		errMsgs = append(errMsgs, err.Error())
	}
	msg := "redisc: failed to get a connection"
	if len(errMsgs) > 0 {
		msg += "\n"
		msg += strings.Join(errMsgs, "\n")
	}
	return nil, "", errors.New(msg)
}

func (c *Cluster) getConn(preferredSlot int, forceDial, readOnly bool) (conn redis.Conn, addr string, err error) {
	if preferredSlot < 0 {
		return c.getRandomConn(forceDial, readOnly)
	}
	conn, addr, err = c.getConnForSlot(preferredSlot, forceDial, readOnly)
	if err == nil {
		return conn, addr, nil
	}
	if err != errNoNodeForSlot {
		if readOnly {
			return nil, "", err
		}
		return c.getRandomConn(forceDial, readOnly)
	}

	c.needsRefresh(nil)
	conn, addr, err = c.getRandomConn(forceDial, readOnly)
	if err != nil {
		// A refresh can retire a startup pool while Redigo is dialing it.
		// Check the newly discovered route once, before sending any command.
		if next, target, e := c.getConnForSlot(preferredSlot, forceDial, readOnly); e != errNoNodeForSlot {
			return next, target, e
		}
	}
	return conn, addr, err
}

func (c *Cluster) initNodesLocked() {
	// populate nodes lazily, only once
	if c.masters == nil {
		c.masters = make(map[string]bool, len(c.StartupNodes))
		c.replicas = make(map[string]bool)

		// StartupNodes should be masters
		for _, n := range c.StartupNodes {
			c.masters[n] = true
		}
	}
}

func (c *Cluster) getNodeAddrs(preferReplicas bool) (addrs []string, replicas bool) {
	c.mu.Lock()
	c.initNodesLocked()
	from := c.masters
	if preferReplicas && len(c.replicas) > 0 {
		from = c.replicas
		replicas = true
	}

	// grab a slice of addresses
	addrs = make([]string, 0, len(from))
	for addr := range from {
		addrs = append(addrs, addr)
	}
	c.mu.Unlock()

	return addrs, replicas
}

// Dial returns a connection the same way as Get, but it guarantees that the
// connection will not be managed by the pool, even if CreatePool is set. The
// actual returned type is *Conn, see its documentation for details.
func (c *Cluster) Dial() (redis.Conn, error) {
	c.mu.Lock()
	err := c.err
	c.mu.Unlock()

	if err != nil {
		return nil, err
	}

	return &Conn{
		cluster:   c,
		forceDial: true,
	}, nil
}

// Get returns a redis.Conn interface that can be used to call redis commands
// on the cluster. The application must close the returned connection. The
// actual returned type is *Conn, see its documentation for details.
func (c *Cluster) Get() redis.Conn {
	c.mu.Lock()
	err := c.err
	c.mu.Unlock()

	return &Conn{
		cluster: c,
		err:     err,
	}
}

// EachNode calls fn for each node in the cluster, with a connection bound to
// that node. The connection is automatically closed (and potentially returned
// to the pool if Cluster.CreatePool is set) after the function executes. Note
// that conn is not a RetryConn and using one is inappropriate, as the goal of
// EachNode is to connect to specific nodes, not to target specific keys. The
// visited nodes are those that are known at the time of the call - it does not
// force a refresh of the cluster layout. If no nodes are known, it returns an
// error.
//
// If fn returns an error, no more nodes are visited and that error is returned
// by EachNode. If replicas is true, it will visit each replica node instead,
// otherwise the primary nodes are visited. Keep in mind that if replicas is
// true, it will visit all known replicas - which is great e.g. to run
// diagnostics on each node, but can be surprising if the goal is e.g. to
// collect all keys, as it is possible that more than one node is acting as
// replica for the same primary, meaning that the same keys could be seen
// multiple times - you should be prepared to handle this scenario. The
// connection provided to fn is not a ReadOnly connection (conn.ReadOnly hasn't
// been called on it), it is up to fn to execute the READONLY redis command if
// required.
func (c *Cluster) EachNode(replicas bool, fn func(addr string, conn redis.Conn) error) error {
	addrs, ok := c.getNodeAddrs(replicas)
	if len(addrs) == 0 || replicas && !ok {
		return errors.New("redisc: no known node address")
	}

	for _, addr := range addrs {
		conn, err := c.getConnForAddr(addr, false)
		cconn := &Conn{
			cluster:   c,
			boundAddr: addr,
			rc:        conn,
			// in case of error, create a failed connection and still call fn, so
			// that it can decide whether or not to keep visiting nodes.
			err: err,
		}
		err = func() error {
			defer cconn.Close()
			return fn(addr, cconn)
		}()
		if err != nil {
			return err
		}
	}
	return nil
}

// Close releases the resources used by the cluster. It closes all the pools
// that were created, if any.
func (c *Cluster) Close() error {
	c.mu.Lock()
	if err := c.err; err != nil {
		c.mu.Unlock()
		return err
	}
	c.err = errors.New("redisc: closed")
	// Keep the map for Stats, but run arbitrary connection cleanup unlocked.
	pools := make([]*redis.Pool, 0, len(c.pools)+len(c.readPools))
	for _, pool := range c.pools {
		pools = append(pools, pool)
	}
	for _, pool := range c.readPools {
		pools = append(pools, pool)
	}
	c.mu.Unlock()
	for _, pool := range pools {
		pool.Close()
	}
	return nil
}

// Stats returns the current statistics for all pools. Keys are node's
// addresses.
func (c *Cluster) Stats() map[string]redis.PoolStats {
	c.mu.RLock()
	defer c.mu.RUnlock()

	stats := make(map[string]redis.PoolStats, len(c.pools))
	for address, pool := range c.pools {
		stats[address] = pool.Stats()
	}
	for address, pool := range c.readPools {
		all, read := stats[address], pool.Stats()
		all.ActiveCount += read.ActiveCount
		all.IdleCount += read.IdleCount
		all.WaitCount += read.WaitCount
		all.WaitDuration += read.WaitDuration
		stats[address] = all
	}
	return stats
}
