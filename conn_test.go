package redisc

import (
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/oliver006/redigo/redis"
	"github.com/oliver006/redisc/redistest"
	"github.com/oliver006/redisc/redistest/resp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Test the conn.ReadOnly behaviour in a cluster setup with 1 replica per
// node.
func testConnReadOnlyWithReplicas(t *testing.T, ports []string) {
	t.Run("bind random without node", func(t *testing.T) {
		c := &Cluster{}
		defer c.Close()
		testWithReplicaBindRandomWithoutNode(t, c)
	})

	t.Run("bind empty slot", func(t *testing.T) {
		c := &Cluster{StartupNodes: []string{ports[0]}}
		defer c.Close()
		testWithReplicaBindEmptySlot(t, c)
	})

	t.Run("with refresh", func(t *testing.T) {
		c := &Cluster{StartupNodes: []string{ports[0]}}
		defer c.Close()
		testWithReplicaClusterRefresh(t, c, ports)

		// at this point the cluster has refreshed its mapping
		testReadWriteFromReplica(t, c, ports[redistest.NumClusterNodes:])

		testReadOnlyWithRandomConn(t, c, ports[redistest.NumClusterNodes:])

		testRetryReadOnlyConn(t, c, ports[:redistest.NumClusterNodes], ports[redistest.NumClusterNodes:])
	})
}

func testRetryReadOnlyConn(t *testing.T, c *Cluster, masters []string, replicas []string) {
	conn := c.Get().(*Conn)
	defer conn.Close()

	assert.NoError(t, ReadOnlyConn(conn), "ReadOnly")
	rc, _ := RetryConn(conn, 4, time.Second)

	// keys "a" and "b" are not in the same slot - bind to "a" and
	// then ask for "b" to force a redirect.
	assert.NoError(t, BindConn(conn, "a"), "Bind")
	addr1 := assertBoundTo(t, conn, replicas)

	if _, err := rc.Do("GET", "b"); assert.NoError(t, err, "GET b") {
		addr2 := assertBoundTo(t, conn, replicas)
		assert.NotEqual(t, addr1, addr2, "Bound to different replica")

		// conn is now bound to the node serving slot "b". Send a READWRITE
		// command and get "b" again, should re-bind to the same slot, but to
		// the master.
		_, err := rc.Do("READWRITE")
		assert.NoError(t, err, "READWRITE")
		if _, err := rc.Do("GET", "b"); assert.NoError(t, err, "GET b") {
			addr3 := assertBoundTo(t, conn, masters)
			assert.NotEqual(t, addr2, addr3, "Bound to the master")
		}
	}
}

// assert that conn is bound to one of the specified ports.
func assertBoundTo(t *testing.T, conn *Conn, ports []string) string {
	conn.mu.Lock()
	addr := conn.boundAddr
	conn.mu.Unlock()

	found := false
	for _, port := range ports {
		if strings.HasSuffix(addr, port) {
			found = true
			break
		}
	}
	assert.True(t, found, "Bound address")
	return addr
}

func testReadOnlyWithRandomConn(t *testing.T, c *Cluster, replicas []string) {
	conn := c.Get().(*Conn)
	defer conn.Close()

	assert.NoError(t, ReadOnlyConn(conn), "ReadOnlyConn")
	assert.NoError(t, BindConn(conn), "BindConn")

	// it should now be bound to a random replica
	assertBoundTo(t, conn, replicas)
}

// WAIT applies to the writes made on this connection. Seeing the replica
// in CLUSTER SLOTS doesn't mean it has received those writes yet.
func waitForReplication(t *testing.T, conn redis.Conn) {
	t.Helper()
	n, err := redis.Int(conn.Do("WAIT", 1, 5000))
	require.NoError(t, err, "WAIT")
	require.Equal(t, 1, n, "replica did not acknowledge the write")
}

func testReadWriteFromReplica(t *testing.T, c *Cluster, replicas []string) {
	conn1 := c.Get()
	defer conn1.Close()

	_, err := conn1.Do("SET", "k1", "a")
	require.NoError(t, err, "SET on master")
	waitForReplication(t, conn1)

	conn2 := c.Get().(*Conn)
	defer conn2.Close()
	require.NoError(t, ReadOnlyConn(conn2))

	got, err := redis.String(conn2.Do("GET", "k1"))
	require.NoError(t, err, "GET from replica")
	assert.Equal(t, "a", got, "expected value")

	// bound address should be a replica
	assertBoundTo(t, conn2, replicas)

	// write command should fail with a MOVED
	if _, err = conn2.Do("SET", "k1", "b"); assert.Error(t, err, "SET on ReadOnly conn") {
		assert.Contains(t, err.Error(), "MOVED", "MOVED error")
	}

	// sending READWRITE switches the connection back to read from master
	_, err = conn2.Do("READWRITE")
	assert.NoError(t, err, "READWRITE")

	// now even a GET fails with a MOVED
	if _, err = conn2.Do("GET", "k1"); assert.Error(t, err, "GET on replica conn after READWRITE") {
		assert.Contains(t, err.Error(), "MOVED", "MOVED error")
	}
}

func testWithReplicaBindEmptySlot(t *testing.T, c *Cluster) {
	conn := c.Get()
	defer conn.Close()

	// The startup node does not own this slot. Bind must first discover it.
	require.NoError(t, BindConn(conn, "a"))
	_, err := conn.Do("GET", "a")
	require.NoError(t, err)

	waitForClusterRefresh(t, c, func() {
		for i, v := range c.mapping {
			if !assert.NotEmpty(t, v, "Addr for %d", i) {
				break
			}
		}
	})
}

func testWithReplicaBindRandomWithoutNode(t *testing.T, c *Cluster) {
	conn := c.Get()
	defer conn.Close()
	if err := conn.(*Conn).Bind(); assert.Error(t, err, "Bind fails") {
		assert.Contains(t, err.Error(), "failed to get a connection", "expected message")
	}
}

func testWithReplicaClusterRefresh(t *testing.T, c *Cluster, ports []string) {
	err := c.Refresh()
	if assert.NoError(t, err, "Refresh") {
		var prev string
		pix := -1
		for ix, node := range c.mapping {
			if assert.Equal(t, 2, len(node), "Mapping for slot %d must have 2 nodes", ix) {
				if node[0] != prev || ix == len(c.mapping)-1 {
					prev = node[0]
					t.Logf("%5d: %s\n", ix, node[0])
					pix++
				}
				if assert.NotEmpty(t, node[0]) {
					split0, split1 := strings.Index(node[0], ":"), strings.Index(node[1], ":")
					assert.Contains(t, ports, node[0][split0:], "expected address")
					assert.Contains(t, ports, node[1][split1:], "expected address")
				}
			} else {
				break
			}
		}
	}
}

func testConnReadOnlyNoReplica(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: []string{ports[0]},
	}
	defer c.Close()
	require.NoError(t, c.Refresh(), "Refresh")

	conn := c.Get()
	defer conn.Close()
	cc := conn.(*Conn)
	assert.NoError(t, cc.ReadOnly(), "ReadOnly")

	direct, err := c.Dial()
	require.NoError(t, err)
	require.NoError(t, ReadOnlyConn(direct))
	require.NoError(t, direct.Send("SET", "buffered{b}", 1))
	require.NoError(t, direct.Close())
	v0, err := cc.Do("GET", "buffered{b}")
	require.NoError(t, err)
	require.Nil(t, v0)

	// both get and set work, because the connection is on a master
	_, err = cc.Do("SET", "b", 1)
	assert.NoError(t, err, "SET")
	v, err := redis.Int(cc.Do("GET", "b"))
	if assert.NoError(t, err, "GET") {
		assert.Equal(t, 1, v, "expected result")
	}

	conn2 := c.Get()
	defer conn2.Close()
	cc2 := conn2.(*Conn)
	assert.NoError(t, cc2.Bind(), "Bind")
	assert.Error(t, cc2.ReadOnly(), "ReadOnly after Bind")
}

func testConnBind(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: ports,
		DialOptions:  []redis.DialOption{redis.DialConnectTimeout(2 * time.Second)},
	}
	defer c.Close()
	require.NoError(t, c.Refresh(), "Refresh")

	conn := c.Get()
	defer conn.Close()

	if err := BindConn(conn, "A", "B"); assert.Error(t, err, "Bind with different keys") {
		assert.Contains(t, err.Error(), "keys do not belong to the same slot", "expected message")
	}
	assert.NoError(t, BindConn(conn, "A"), "Bind")
	if err := BindConn(conn, "B"); assert.Error(t, err, "Bind after Bind") {
		assert.Contains(t, err.Error(), "connection already bound", "expected message")
	}

	conn2 := c.Get()
	defer conn2.Close()

	assert.NoError(t, BindConn(conn2), "Bind without key")
}

func testConnBlankDo(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: ports,
		DialOptions:  []redis.DialOption{redis.DialConnectTimeout(2 * time.Second)},
	}
	defer c.Close()
	require.NoError(t, c.Refresh(), "Refresh")

	conn := c.Get()
	defer conn.Close()
	cconn := conn.(*Conn)

	_, err := conn.Do("")
	assert.NoError(t, err)
	assert.Nil(t, cconn.rc)

	err = BindConn(conn, "A")
	assert.NoError(t, err, "Bind")
	assert.NotNil(t, cconn.rc)
}

func testConnWithTimeout(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: []string{ports[0]},
		DialOptions: []redis.DialOption{
			redis.DialConnectTimeout(2 * time.Second),
			redis.DialReadTimeout(time.Second),
		},
	}
	defer c.Close()
	require.NoError(t, c.Refresh(), "Refresh")

	testConnDoWithTimeout(t, c)
	testConnReceiveWithTimeout(t, c)
}

func testConnDoWithTimeout(t *testing.T, c *Cluster) {
	conn1 := c.Get().(*Conn)
	defer conn1.Close()

	// Do fails because the default timeout is 1s, but command blocks for 2s
	_, err1 := conn1.Do("BLPOP", "x", 2)
	if assert.Error(t, err1, "Do") {
		if assert.IsType(t, &net.OpError{}, err1) {
			oe := err1.(*net.OpError)
			assert.True(t, oe.Timeout(), "is timeout")
		}
	}

	conn2 := c.Get().(*Conn)
	defer conn2.Close()

	// DoWithTimeout succeeds because overrides timeout with 3s.
	v2, err2 := conn2.DoWithTimeout(time.Second*3, "BLPOP", "x", 2)
	assert.NoError(t, err2, "DoWithTimeout")
	assert.Equal(t, nil, v2, "expected result")
}

func testConnReceiveWithTimeout(t *testing.T, c *Cluster) {
	conn1 := c.Get().(*Conn)
	defer conn1.Close()

	assert.NoError(t, conn1.Send("BLPOP", "x", 2), "Send")
	assert.NoError(t, conn1.Flush(), "Flush")

	// Receive fails with its default timeout of 1s vs Block command for 2s
	_, err1 := conn1.Receive()
	if assert.Error(t, err1, "Receive") {
		if assert.IsType(t, &net.OpError{}, err1) {
			oe := err1.(*net.OpError)
			assert.True(t, oe.Timeout(), "is timeout")
		}
	}

	conn2 := c.Get().(*Conn)
	defer conn2.Close()

	// ReceiveWithTimeout succeeds with timeout of 3s vs Block command for 2s
	assert.NoError(t, conn2.Send("BLPOP", "x", 2), "Send")
	assert.NoError(t, conn2.Flush(), "Flush")
	v2, err2 := conn2.ReceiveWithTimeout(time.Second * 3)
	assert.NoError(t, err2, "ReceiveWithTimeout")
	assert.Equal(t, nil, v2, "expected result")
}

func TestConnClose(t *testing.T) {
	c := &Cluster{
		StartupNodes: []string{":6379"},
	}
	defer c.Close()

	conn := c.Get()
	require.NoError(t, conn.Close(), "Close")

	_, err := conn.Do("A")
	if assert.Error(t, err, "Do after Close") {
		assert.Contains(t, err.Error(), "redisc: closed", "expected message")
	}
	if assert.Error(t, conn.Err(), "Err after Close") {
		assert.Contains(t, err.Error(), "redisc: closed", "expected message")
	}
	if assert.Error(t, conn.Close(), "Close after Close") {
		assert.Contains(t, err.Error(), "redisc: closed", "expected message")
	}
	if assert.Error(t, conn.Flush(), "Flush after Close") {
		assert.Contains(t, err.Error(), "redisc: closed", "expected message")
	}
	if assert.Error(t, conn.Send("A"), "Send after Close") {
		assert.Contains(t, err.Error(), "redisc: closed", "expected message")
	}
	_, err = conn.Receive()
	if assert.Error(t, err, "Receive after Close") {
		assert.Contains(t, err.Error(), "redisc: closed", "expected message")
	}
	cc := conn.(*Conn)
	if assert.Error(t, cc.Bind("A"), "Bind after Close") {
		assert.Contains(t, err.Error(), "redisc: closed", "expected message")
	}
	if assert.Error(t, cc.ReadOnly(), "ReadOnly after Close") {
		assert.Contains(t, err.Error(), "redisc: closed", "expected message")
	}
}

func TestIsRedisError(t *testing.T) {
	err := error(redis.Error("CROSSSLOT some message"))
	assert.True(t, IsCrossSlot(err), "CrossSlot")
	assert.False(t, IsTryAgain(err), "CrossSlot")
	err = redis.Error("TRYAGAIN some message")
	assert.False(t, IsCrossSlot(err), "TryAgain")
	assert.True(t, IsTryAgain(err), "TryAgain")
	err = io.EOF
	assert.False(t, IsCrossSlot(err), "EOF")
	assert.False(t, IsTryAgain(err), "EOF")
	err = redis.Error("ERR some error")
	assert.False(t, IsCrossSlot(err), "ERR")
	assert.False(t, IsTryAgain(err), "ERR")
}

func TestParseRedirSlot(t *testing.T) {
	for _, typ := range []string{"MOVED", "ASK"} {
		for _, slot := range []int{0, HashSlots - 1} {
			err := redis.Error(typ + " " + strconv.Itoa(slot) + " localhost:7000")
			re := ParseRedir(err)
			require.NotNil(t, re)
			assert.Equal(t, slot, re.NewSlot)
		}
		for _, slot := range []string{"-1", strconv.Itoa(HashSlots), "18446744073709551616", "12x", ""} {
			err := redis.Error(typ + " " + slot + " localhost:7000")
			assert.Nil(t, ParseRedir(err), err)
		}
	}
}

func redirectConn(t *testing.T, reply string) *Conn {
	t.Helper()
	s := redistest.StartMockServer(t, func(cmd string, _ ...string) interface{} {
		if cmd == "READWRITE" {
			return resp.OK{}
		}
		return resp.Error(reply)
	})
	t.Cleanup(s.Close)

	// Suppress background discovery so only the redirect can change the route.
	c := &Cluster{
		refreshing:  true,
		DialOptions: []redis.DialOption{redis.DialReadTimeout(time.Second)},
	}
	c.mapping[Slot("key")] = []string{"127.0.0.1" + s.Addr}
	conn := c.Get().(*Conn)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestInvalidRedirectSlot(t *testing.T) {
	for _, reply := range []string{"MOVED -1 localhost:7000", "ASK 16384 localhost:7000"} {
		t.Run(reply, func(t *testing.T) {
			conn := redirectConn(t, reply)
			// Read-only retries also look up the slot for ASK replies.
			require.NoError(t, ReadOnlyConn(conn))
			require.NoError(t, conn.Send("GET", "key"))
			require.NoError(t, conn.Flush())
			_, err := conn.Receive()
			require.Equal(t, redis.Error(reply), err)

			rc, err := RetryConn(conn, 2, 0)
			require.NoError(t, err)
			_, err = rc.Do("GET", "key")
			require.Equal(t, redis.Error(reply), err)
		})
	}
}

func TestReceiveMoved(t *testing.T) {
	slot := Slot("key")
	for addr, want := range map[string]string{
		"::1:19002": "[::1]:19002",
		":19002":    "127.0.0.1:19002",
	} {
		reply := "MOVED " + strconv.Itoa(slot) + " " + addr
		conn := redirectConn(t, reply)
		require.NoError(t, conn.Send("GET", "key"))
		require.NoError(t, conn.Flush())
		_, err := conn.ReceiveWithTimeout(time.Second)
		require.Equal(t, redis.Error(reply), err)
		assert.Equal(t, []string{want}, conn.cluster.mapping[slot])
	}
}

func TestIPv6Redirects(t *testing.T) {
	for _, typ := range []string{"MOVED", "ASK"} {
		for addr, want := range map[string]string{
			"::1:19002":          "[::1]:19002",
			"2001:db8::a:6379":   "[2001:db8::a]:6379",
			"[::1]:19002":        "[::1]:19002",
			"127.0.0.1:6379":     "127.0.0.1:6379",
			"redis.example:6379": "redis.example:6379",
			":19002":             ":19002",
		} {
			err := redis.Error(typ + " 12182 " + addr)
			re := ParseRedir(err)
			require.NotNil(t, re)
			assert.Equal(t, want, re.Addr)
			assert.Equal(t, err.Error(), re.Error())
		}
	}
}

func TestRedirectHost(t *testing.T) {
	for _, tc := range []struct{ source, target, want string }{
		{"[::1]:19000", ":19002", "[::1]:19002"},
		{"192.0.2.1:19000", ":19002", "192.0.2.1:19002"},
		{"source.example:19000", ":19002", "source.example:19002"},
		{"source.example:19000", "other.example:19002", "other.example:19002"},
	} {
		c := &Conn{cluster: &Cluster{}, boundAddr: tc.source}
		for _, typ := range []string{"MOVED", "ASK"} {
			err := redis.Error(typ + " 12182 " + tc.target)
			re := c.parseRedir(err)
			require.NotNil(t, re)
			assert.Equal(t, tc.want, re.Addr, "%s from %s", err, tc.source)
			assert.Equal(t, err.Error(), re.Error())
		}
	}
}

func TestInvalidRedirectAddress(t *testing.T) {
	for _, addr := range []string{
		"localhost", "localhost:", "localhost:0", "localhost:-1", "localhost:+1",
		"[::1]:65536", "host:redis", "host:7:1", "[host]:7", "[::1:7", "[]:7",
		"redis://host:7", "user@host:7", "host/path:7", "a..b:7", "?:7", "127.0.0.256:7",
	} {
		require.Nil(t, ParseRedir(redis.Error("MOVED 1 "+addr)), addr)
		require.Nil(t, ParseRedir(redis.Error("ASK 1 "+addr)), addr)
	}
}

func TestDisallowedRedirect(t *testing.T) {
	for _, typ := range []string{"MOVED", "ASK"} {
		slot := Slot("key")
		reply := typ + " " + strconv.Itoa(slot) + " :7000"
		c := redirectConn(t, reply)
		old := c.cluster.mapping[slot]
		c.cluster.AllowNode = func(addr string) bool {
			require.Equal(t, "127.0.0.1:7000", addr)
			return false
		}
		rc, err := RetryConn(c, 2, 0)
		require.NoError(t, err)
		_, err = rc.Do("GET", "key")
		require.Equal(t, redis.Error(reply), err)
		require.Equal(t, old, c.cluster.mapping[slot])
		require.Equal(t, old[0], c.boundAddr)
	}
}

type testKey struct{ calls int }

func (k *testKey) RedisArg() interface{} {
	k.calls++
	return []byte("custom")
}

type durationKey time.Duration

func (k durationKey) RedisArg() interface{} { return time.Duration(k) }
func (durationKey) String() string          { return "unused" }

func TestInvalidKeyDoesNotBind(t *testing.T) {
	c := &Cluster{}
	conn := c.Get().(*Conn)
	defer conn.Close()
	rc, err := RetryConn(conn, 2, 0)
	require.NoError(t, err)
	for _, key := range []interface{}{nil, (*testKey)(nil), (*time.Duration)(nil), []int{1}} {
		_, err := conn.Do("GET", key)
		require.ErrorContains(t, err, "key")
		require.ErrorContains(t, conn.Send("GET", key), "key")
		_, err = rc.Do("GET", key)
		require.ErrorContains(t, err, "key")
		require.Nil(t, conn.rc)
	}
}

func TestKeyRoutingMatchesWire(t *testing.T) {
	type binaryKey []byte
	type flagKey bool
	s := redistest.StartMockServer(t, func(_ string, args ...string) interface{} {
		return args[0]
	})
	defer s.Close()
	custom := &testKey{}
	for _, tc := range []struct {
		key  interface{}
		wire string
	}{
		{12345, "12345"}, {int64(-9123), "-9123"}, {1.25, "1.25"}, {1e20, "1e+20"},
		{time.Duration(23), "23ns"}, {durationKey(time.Second), "1s"},
		{net.IPv4(192, 0, 2, 1), "192.0.2.1"},
		{binaryKey("bytes"), "bytes"}, {flagKey(true), "1"},
		{uint64(123), "123"}, {float32(1.25), "1.25"},
		{true, "1"}, {false, "0"}, {"", ""}, {[]byte("a\x00b"), "a\x00b"}, {custom, "custom"},
	} {
		// Only the correct slot has a route.
		c := &Cluster{refreshing: true}
		c.mapping[Slot(tc.wire)] = []string{s.Addr}
		args := []interface{}{tc.key}
		conn := c.Get()
		got, err := redis.String(conn.Do("GET", args...))
		require.NoError(t, err)
		require.Equal(t, tc.wire, got)
		require.NoError(t, conn.Close())
		conn = c.Get()
		require.NoError(t, conn.Send("GET", args...))
		require.NoError(t, conn.Flush())
		got, err = redis.String(conn.Receive())
		require.NoError(t, err)
		require.Equal(t, tc.wire, got)
		require.NoError(t, conn.Close())
		require.Equal(t, tc.key, args[0])
	}
	require.Equal(t, 2, custom.calls)
}

func TestBindUnavailableOwner(t *testing.T) {
	s := redistest.StartMockServer(t, func(string, ...string) interface{} { return resp.OK{} })
	defer s.Close()
	c := &Cluster{StartupNodes: []string{s.Addr}, CreatePool: func(addr string, opts ...redis.DialOption) (*redis.Pool, error) {
		if addr != s.Addr {
			return nil, io.EOF
		}
		return createPool(addr, opts...)
	}}
	defer c.Close()
	c.mapping[Slot("key")] = []string{"unavailable:7000"}
	conn := c.Get().(*Conn)
	defer conn.Close()
	require.ErrorIs(t, conn.Bind("key"), io.EOF)
	require.Empty(t, conn.boundAddr)
	require.NoError(t, conn.Bind())
}

func TestReplicaRejectsReadOnly(t *testing.T) {
	s := redistest.StartMockServer(t, func(cmd string, _ ...string) interface{} {
		if cmd != "READONLY" {
			t.Errorf("unexpected command %s", cmd)
		}
		return resp.Error("ERR READONLY rejected")
	})
	defer s.Close()
	c := &Cluster{masters: map[string]bool{"primary": true}, replicas: map[string]bool{s.Addr: true}}
	defer c.Close()
	c.mapping[Slot("key")] = []string{"primary", s.Addr}
	for _, keys := range [][]string{nil, {"key"}} {
		conn := c.Get().(*Conn)
		require.NoError(t, conn.ReadOnly())
		require.ErrorContains(t, conn.Bind(keys...), "READONLY rejected")
		require.Empty(t, conn.boundAddr)
		require.NoError(t, conn.Close())
	}
}

func testReplicaPool(t *testing.T, ports []string) {
	c := &Cluster{StartupNodes: ports, CreatePool: createPool}
	defer c.Close()
	require.NoError(t, c.Refresh())
	addr := c.mapping[Slot("k")][1]
	borrow := func() (redis.Conn, int64) {
		conn := c.Get()
		require.NoError(t, ReadOnlyConn(conn))
		require.NoError(t, BindConn(conn, "k"))
		id, err := redis.Int64(conn.Do("CLIENT", "ID"))
		require.NoError(t, err)
		return conn, id
	}
	first, id := borrow()
	_, err := first.Do("READWRITE")
	require.NoError(t, err)
	require.NoError(t, first.Close())
	require.Positive(t, c.Stats()[addr].IdleCount)
	second, id2 := borrow()
	require.Equal(t, id, id2)
	_, err = second.Do("GET", "k")
	require.NoError(t, err)
	require.NoError(t, second.Close())
	ordinary, err := c.getConnForAddr(addr, false)
	require.NoError(t, err)
	defer ordinary.Close()
	_, err = ordinary.Do("GET", "k")
	require.NotNil(t, ParseRedir(err))
}

func TestNegativeTimeoutBeforeBinding(t *testing.T) {
	c := &Cluster{}
	conn := c.Get().(*Conn)
	defer conn.Close()
	rc, err := RetryConn(conn, 3, 0)
	require.NoError(t, err)
	for _, candidate := range []redis.Conn{conn, rc} {
		_, err = redis.DoWithTimeout(candidate, -time.Second, "INCR", "key")
		require.ErrorIs(t, err, errNegativeTimeout)
	}
	_, err = redis.ReceiveWithTimeout(conn, -1)
	require.ErrorIs(t, err, errNegativeTimeout)
	require.Nil(t, conn.rc)
}

func TestDrainMoved(t *testing.T) {
	conn := redirectConn(t, "MOVED 12 localhost:6381")
	require.NoError(t, conn.Send("GET", "key"))
	v, err := conn.Do("")
	require.NoError(t, err)
	require.Equal(t, []interface{}{redis.Error("MOVED 12 localhost:6381")}, v)
	require.Equal(t, []string{"localhost:6381"}, conn.cluster.mapping[12])
}

func TestInvalidConnectionState(t *testing.T) {
	var nilConn *Conn
	_, err := RetryConn(nilConn, 2, 0)
	require.Error(t, err)
	c := &Cluster{}
	conn := c.Get()
	require.NoError(t, conn.Close())
	require.NoError(t, c.Close())
	for _, closed := range []redis.Conn{conn, c.Get()} {
		_, err = closed.Do("")
		require.ErrorContains(t, err, "redisc: closed")
	}
}
