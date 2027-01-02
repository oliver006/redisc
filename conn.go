package redisc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oliver006/redigo/redis"
)

var errNegativeTimeout = errors.New("redisc: negative read timeout")

var _ redis.ConnWithTimeout = (*Conn)(nil)

// Conn is a redis cluster connection. When returned by Get or Dial, it is not
// yet bound to any node in the cluster.  Only when a call to Do, Send, Receive
// or Bind is made is a connection to a specific node established:
//
//   - if Do or Send is called first, the command's first parameter is
//     assumed to be the key, and its slot is used to find the node
//   - if Receive is called first, or if Do or Send is called first but with
//     no parameter for the command (or no command), a random node is selected
//     in the cluster
//   - if Bind is called first, the node corresponding to the slot of the
//     specified key(s) is selected
//
// Because Get and Dial return a redis.Conn interface, a type assertion can be
// used to call Bind or ReadOnly on this concrete Conn type:
//
//	redisConn := cluster.Get()
//	if conn, ok := redisConn.(*redisc.Conn); ok {
//	  if err := conn.Bind("my-key"); err != nil {
//	    // handle error
//	  }
//	}
//
// Alternatively, the package-level BindConn or ReadOnlyConn helper functions
// may be used.
type Conn struct {
	cluster   *Cluster // immutable
	forceDial bool     // immutable

	// redigo allows concurrent reader and writer (conn.Receive and
	// conn.Send/conn.Flush), a mutex is needed to protect concurrent accesses.
	mu        sync.Mutex
	readOnly  bool
	multi     bool
	watching  bool
	pending   int
	boundAddr string
	err       error
	rc        redis.Conn
}

// RedirError is a cluster redirection error. It indicates that the redis node
// returned either a MOVED or an ASK error, as specified by the Type field.
type RedirError struct {
	// Type indicates if the redirection is a MOVED or an ASK.
	Type string
	// NewSlot is the slot number of the redirection.
	NewSlot int
	// Addr is the node address to redirect to.
	Addr string

	raw string
}

// Error returns the error message of a RedirError. This is the message as
// received from redis.
func (e *RedirError) Error() string {
	return e.raw
}

func isRedisErr(err error, typ string) bool {
	var re redis.Error
	if !errors.As(err, &re) {
		return false
	}
	parts := strings.Fields(re.Error())
	return len(parts) > 0 && parts[0] == typ
}

// IsTryAgain returns true if the error is a redis cluster error of type
// TRYAGAIN, meaning that the command is valid, but the cluster is in an
// unstable state and it can't complete the request at the moment.
func IsTryAgain(err error) bool {
	return isRedisErr(err, "TRYAGAIN")
}

// IsCrossSlot returns true if the error is a redis cluster error of type
// CROSSSLOT, meaning that a command was sent with keys from different slots.
func IsCrossSlot(err error) bool {
	return isRedisErr(err, "CROSSSLOT")
}

// ParseRedir returns a RedirError for a MOVED or ASK error with a valid
// slot and node address. It returns nil otherwise.
func ParseRedir(err error) *RedirError {
	var re redis.Error
	if !errors.As(err, &re) {
		return nil
	}
	parts := strings.Fields(re.Error())
	if len(parts) != 3 || (parts[0] != "MOVED" && parts[0] != "ASK") {
		return nil
	}
	slot, err := strconv.ParseUint(parts[1], 10, 16)
	if err != nil || slot >= HashSlots {
		return nil
	}
	i := strings.LastIndexByte(parts[2], ':')
	if i < 0 {
		return nil
	}
	port, err := strconv.ParseUint(parts[2][i+1:], 10, 16)
	if err != nil {
		return nil
	}
	addr, ok := nodeAddress(parts[2][:i], int(port))
	if !ok {
		return nil
	}
	return &RedirError{
		Type:    parts[0],
		NewSlot: int(slot),
		Addr:    addr,
		raw:     re.Error(),
	}
}

func (c *Conn) parseRedir(err error) *RedirError {
	re := ParseRedir(err)
	if re == nil {
		return nil
	}
	// An empty host refers to the node that sent the redirect.
	if strings.HasPrefix(re.Addr, ":") {
		c.mu.Lock()
		host, _, err := net.SplitHostPort(c.boundAddr)
		c.mu.Unlock()
		if err != nil {
			return nil
		}
		re.Addr = net.JoinHostPort(host, re.Addr[1:])
	}
	if c.cluster.AllowNode != nil && !c.cluster.AllowNode(re.Addr) {
		return nil
	}
	return re
}

// binds the connection to a specific node, the one holding the slot or a
// random node if slot is -1, iff the connection is not broken and is not
// already bound. It returns the redis conn, true if it successfully bound to
// this slot, or any error.
func (c *Conn) bind(slot int, explicit bool) (rc redis.Conn, ok bool, err error) {
	c.mu.Lock()
	rc, err = c.rc, c.err
	if err == nil {
		if rc == nil {
			get := c.cluster.getConn
			if explicit && slot >= 0 {
				get = c.cluster.getConnForSlot
			}
			conn, addr, err2 := get(slot, c.forceDial, c.readOnly)
			if err2 != nil {
				err = err2
			} else {
				c.rc, rc = conn, conn
				c.boundAddr = addr
				ok = true
			}
		}
	}
	c.mu.Unlock()
	return rc, ok, err
}

// Normalize the routing key and freeze custom arguments without changing
// the caller's slice. Redigo resolves RedisArg before calling String.
func commandArgs(args []interface{}) ([]interface{}, error) {
	var converted []interface{}
	for i, arg := range args {
		switch arg.(type) {
		case string, []byte, int, int64, float64, bool:
			continue
		}
		custom, isArg := arg.(redis.Argument)
		if isArg {
			if v := reflect.ValueOf(arg); v.Kind() == reflect.Ptr && v.IsNil() { //nolint:govet // reflect.Pointer requires Go 1.18.
				return nil, fmt.Errorf("redisc: nil key or argument at index %d", i)
			}
			arg = custom.RedisArg()
		}
		if s, ok := arg.(fmt.Stringer); ok {
			if v := reflect.ValueOf(arg); v.Kind() == reflect.Ptr && v.IsNil() { //nolint:govet // reflect.Pointer requires Go 1.18.
				return nil, fmt.Errorf("redisc: nil key or argument at index %d", i)
			}
			arg = s.String()
		} else if i != 0 && !isArg {
			continue // let Redigo handle ordinary values
		}
		value := wireArg(reflect.ValueOf(arg))
		if value == nil {
			return nil, fmt.Errorf("redisc: unsupported key or argument at index %d of type %T", i, arg)
		}
		if converted == nil {
			converted = append([]interface{}(nil), args...)
		}
		converted[i] = value
	}
	if converted != nil {
		return converted, nil
	}
	return args, nil
}

func wireArg(v reflect.Value) interface{} {
	var key interface{}
	switch v.Kind() {
	case reflect.String:
		key = v.String()
	case reflect.Bool:
		key = v.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		key = v.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		key = v.Uint()
	case reflect.Float32, reflect.Float64:
		key = strconv.FormatFloat(v.Float(), 'g', -1, v.Type().Bits())
	case reflect.Slice:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			key = v.Bytes()
		}
	}
	return key
}

func cmdSlot(_ string, args []interface{}) int {
	if len(args) == 0 {
		return -1
	}
	switch key := args[0].(type) {
	case string:
		return Slot(key)
	case []byte:
		return Slot(string(key))
	case bool:
		if key {
			return Slot("1")
		}
		return Slot("0")
	default:
		return Slot(fmt.Sprint(key))
	}
}

// BindConn is a convenience function that checks if c implements a Bind method
// with the right signature such as the one for a *Conn, and calls that method.
// If c doesn't implement that method, it returns an error.
func BindConn(c redis.Conn, keys ...string) error {
	if cc, ok := c.(interface {
		Bind(...string) error
	}); ok {
		return cc.Bind(keys...)
	}
	return errors.New("redisc: no Bind method")
}

// Bind binds the connection to the cluster node corresponding to the slot of
// the provided keys. If the keys don't belong to the same slot, an error is
// returned and the connection is not bound.  If the connection is already
// bound, an error is returned.  If no key is provided, it binds to a random
// node.
func (c *Conn) Bind(keys ...string) error {
	slot := -1
	for _, k := range keys {
		ks := Slot(k)
		if slot != -1 && ks != slot {
			return errors.New("redisc: keys do not belong to the same slot")
		}
		slot = ks
	}

	_, ok, err := c.bind(slot, true)
	if err == errNoNodeForSlot {
		if err := c.cluster.Refresh(); err != nil {
			return fmt.Errorf("redisc: failed to get a connection for slot %d: %w", slot, err)
		}
		_, ok, err = c.bind(slot, true)
	}
	if err != nil {
		return err
	}
	if !ok {
		// was already bound
		return errors.New("redisc: connection already bound to a node")
	}
	return nil
}

// ReadOnlyConn is a convenience function that checks if c implements a
// ReadOnly method with the right signature such as the one for a *Conn, and
// calls that method. If c doesn't implement that method, it returns an error.
func ReadOnlyConn(c redis.Conn) error {
	if cc, ok := c.(interface {
		ReadOnly() error
	}); ok {
		return cc.ReadOnly()
	}
	return errors.New("redisc: no ReadOnly method")
}

// ReadOnly marks the connection as read-only, meaning that when it is bound to
// a cluster node, it will attempt to connect to a replica instead of the
// master and will automatically emit a READONLY command so that the replica
// agrees to serve read commands. Be aware that reading from a replica may
// return stale data. ReadOnly is a routing preference. When no
// replica is available, writes on the primary can succeed.  See http://redis.io/commands/readonly for more
// details.
//
// If the connection is already bound to a node, either via a call to Do, Send,
// Receive or Bind, ReadOnly returns an error.
func (c *Conn) ReadOnly() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.err != nil {
		return c.err
	}
	if c.rc != nil {
		// was already bound
		return errors.New("redisc: connection already bound to a node")
	}
	c.readOnly = true
	return nil
}

// Do sends a command to the server and returns the received reply.  If the
// connection is not yet bound to a cluster node, it will be after this call,
// based on the rules documented in the Conn type.
func (c *Conn) Do(cmd string, args ...interface{}) (interface{}, error) {
	return c.doCommand(-1, cmd, args...)
}

// DoWithTimeout sends a command to the server and returns the received reply.
// If the connection is not yet bound to a cluster node, it will be after this
// call, based on the rules documented in the Conn type.
//
// The timeout overrides the read timeout set when dialing the connection (in
// the DialOptions of the Cluster).
func (c *Conn) DoWithTimeout(timeout time.Duration, cmd string, args ...interface{}) (interface{}, error) {
	if timeout < 0 {
		return nil, errNegativeTimeout
	}
	return c.doCommand(timeout, cmd, args...)
}

func (c *Conn) doCommand(timeout time.Duration, cmd string, args ...interface{}) (interface{}, error) {
	args, err := commandArgs(args)
	if err != nil {
		return nil, err
	}
	v, _, err := c.do(timeout, false, cmd, args)
	return v, err
}

// Return the parsed redirect to RetryConn so the address policy runs once.
func (c *Conn) do(timeout time.Duration, retry bool, cmd string, args []interface{}) (interface{}, *RedirError, error) {
	// Redigo uses the blank command to drain pending replies. It must not
	// cause a new connection to be opened.
	if cmd == "" && len(args) == 0 {
		c.mu.Lock()
		unbound, err := c.rc == nil, c.err
		c.mu.Unlock()
		if unbound || err != nil {
			return nil, nil, err
		}
	}

	rc, _, err := c.bind(cmdSlot(cmd, args), false)
	if err != nil {
		return nil, nil, err
	}
	var v interface{}
	switch {
	case timeout >= 0:
		v, err = redis.DoWithTimeout(rc, timeout, cmd, args...)
	case retry:
		v, err = doWithLimit(rc, cmd, args...)
	default:
		v, err = rc.Do(cmd, args...)
	}
	if err == nil {
		switch strings.ToUpper(cmd) {
		case "WATCH":
			c.watching = true
		case "UNWATCH":
			if !c.multi {
				c.watching = false
			}
		case "MULTI":
			c.multi = true
		case "EXEC", "DISCARD":
			c.multi, c.watching = false, false
		}
	} else if strings.EqualFold(cmd, "EXEC") && isRedisErr(err, "EXECABORT") {
		c.multi, c.watching = false, false
	}
	if _, serverError := err.(redis.Error); err == nil || serverError {
		// Do drains pending replies before returning a command result.
		c.pending = 0
	}
	if cmd == "" {
		replies, _ := v.([]interface{})
		for _, reply := range replies {
			if e, ok := reply.(redis.Error); ok {
				_ = c.handleRedirect(e)
			}
		}
	}
	return v, c.handleRedirect(err), err
}

// DoContext preserves a shorter dial read timeout. Limit internal commands
// and retries without changing the timeout on normal blocking commands.
func doWithLimit(conn redis.Conn, cmd string, args ...interface{}) (interface{}, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return doBounded(ctx, conn, cmd, args...)
}

// A pooled connection always implements ConnWithContext, even when its
// underlying custom dialer does not. Obtain Redigo's unsupported-interface
// sentinel without issuing a command. Never retry a server or transport error.
var _, noContext = redis.DoContext(nil, context.Background(), "")
var _, noTimeout = redis.DoWithTimeout(nil, 0, "")
var errUnbounded = errors.New("redisc: pool dialer must provide redis.ConnWithContext or redis.ConnWithTimeout for discovery, replica setup and retries")

func doBounded(ctx context.Context, conn redis.Conn, cmd string, args ...interface{}) (interface{}, error) {
	v, err := redis.DoContext(conn, ctx, cmd, args...)
	if err != noContext {
		return v, err
	}
	deadline, _ := ctx.Deadline()
	left := time.Until(deadline)
	if left <= 0 {
		return nil, context.DeadlineExceeded
	}
	v, err = redis.DoWithTimeout(conn, left, cmd, args...)
	if err == noTimeout {
		return nil, errUnbounded
	}
	return v, err
}

func (c *Conn) handleRedirect(err error) *RedirError {
	if err == nil {
		return nil
	}
	re := c.parseRedir(err)
	if re != nil && re.Type == "MOVED" {
		c.cluster.needsRefresh(re)
	}
	return re
}

// Send writes the command to the client's output buffer. If the connection is
// not yet bound to a cluster node, it will be after this call, based on the
// rules documented in the Conn type.
func (c *Conn) Send(cmd string, args ...interface{}) error {
	args, err := commandArgs(args)
	if err != nil {
		return err
	}
	rc, _, err := c.bind(cmdSlot(cmd, args), false)
	if err != nil {
		return err
	}
	// A concurrent reader may receive a reply before Send returns.
	c.mu.Lock()
	c.pending++
	c.mu.Unlock()
	err = rc.Send(cmd, args...)
	if err != nil {
		c.mu.Lock()
		c.pending--
		c.mu.Unlock()
	}
	// Conservatively pin pipelined transactions until confirmed cleanup.
	if err == nil {
		switch strings.ToUpper(cmd) {
		case "MULTI":
			c.multi = true
		case "WATCH":
			c.watching = true
		}
	}
	return err
}

// Receive receives a single reply from the server. If the connection is not
// yet bound to a cluster node, it will be after this call, based on the rules
// documented in the Conn type.
func (c *Conn) Receive() (interface{}, error) {
	return c.receive(-1)
}

// ReceiveWithTimeout receives a single reply from the Redis server.  If the
// connection is not yet bound to a cluster node, it will be after this call,
// based on the rules documented in the Conn type.
//
// The timeout overrides the read timeout set when dialing the connection (in
// the DialOptions of the Cluster).
func (c *Conn) ReceiveWithTimeout(timeout time.Duration) (interface{}, error) {
	if timeout < 0 {
		return nil, errNegativeTimeout
	}
	return c.receive(timeout)
}

func (c *Conn) receive(timeout time.Duration) (v interface{}, err error) {
	rc, _, err := c.bind(-1, false)
	if err != nil {
		return nil, err
	}
	if timeout < 0 {
		v, err = rc.Receive()
	} else if rcwt, ok := rc.(redis.ConnWithTimeout); ok {
		v, err = rcwt.ReceiveWithTimeout(timeout)
	} else {
		return nil, errors.New("redisc: connection does not support ConnWithTimeout")
	}
	if _, serverError := err.(redis.Error); err == nil || serverError {
		c.mu.Lock()
		if c.pending > 0 {
			c.pending--
		}
		c.mu.Unlock()
	}
	_ = c.handleRedirect(err)
	return v, err
}

// Flush flushes the output buffer to the server.
func (c *Conn) Flush() error {
	c.mu.Lock()
	err := c.err
	if err == nil && c.rc != nil {
		err = c.rc.Flush()
	}
	c.mu.Unlock()
	return err
}

// Err returns a non-nil value if the connection is broken. Applications
// should close broken connections.
func (c *Conn) Err() error {
	c.mu.Lock()
	err := c.err
	if err == nil && c.rc != nil {
		err = c.rc.Err()
	}
	c.mu.Unlock()
	return err
}

// Close closes the connection.
func (c *Conn) Close() error {
	c.mu.Lock()
	err := c.err
	if err == nil {
		c.err = errors.New("redisc: closed")
		err = c.closeLocked()
	}
	c.mu.Unlock()
	return err
}

func (c *Conn) closeLocked() (err error) {
	if c.rc != nil {
		// Redigo itself handles pooled session state. Sending a command
		// here would flush uncommitted Send calls even on a direct dial.
		err = c.rc.Close()
	}
	return err
}
