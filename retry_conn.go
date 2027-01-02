package redisc

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/oliver006/redigo/redis"
)

var _ redis.ConnWithTimeout = (*retryConn)(nil)

var errPending = errors.New("redisc: drain pipeline replies before retrying")

// RetryConn wraps a *Conn and automatically follows MOVED and ASK replies
// and retries TRYAGAIN errors. It supports Do, DoWithTimeout, Close and Err.
// Pipelining is unsupported. Bind to the correct slot before WATCH or MULTI.
// Bind before EVAL, EVALSHA and FCALL. These can return cluster-like errors
// after writing data and are never automatically replayed.
// During a transaction, errors are returned without retrying individual commands.
//
// maxAtt includes the initial command. Values less than one allow one
// attempt. tryAgainDelay applies only between attempts after TRYAGAIN.
//
// Do uses the dial timeout settings for the initial command. Each retry,
// including ASKING, has a five-second limit or the dial read timeout if
// shorter. redis.DoWithTimeout overrides the read timeout for each attempt.
func RetryConn(c redis.Conn, maxAtt int, tryAgainDelay time.Duration) (redis.Conn, error) {
	cc, ok := c.(*Conn)
	if !ok {
		return nil, errors.New("redisc: connection is not a *Conn")
	}
	if cc != nil && cc.pending != 0 {
		return nil, errPending
	}
	if maxAtt < 1 {
		maxAtt = 1
	}
	return &retryConn{c: cc, maxAttempts: maxAtt, tryAgainDelay: tryAgainDelay}, nil
}

type retryConn struct {
	c *Conn

	maxAttempts   int           // immutable
	tryAgainDelay time.Duration // immutable
}

func (rc *retryConn) Do(cmd string, args ...interface{}) (interface{}, error) {
	return rc.do(-1, cmd, args...)
}

func (rc *retryConn) DoWithTimeout(timeout time.Duration, cmd string, args ...interface{}) (interface{}, error) {
	if timeout < 0 {
		return nil, errNegativeTimeout
	}
	return rc.do(timeout, cmd, args...)
}

func (rc *retryConn) do(timeout time.Duration, cmd string, args ...interface{}) (interface{}, error) {
	if rc.c.pending != 0 {
		return nil, errPending
	}
	args, err := commandArgs(args)
	if err != nil {
		return nil, err
	}
	if rc.c.multi || rc.c.watching || writableScript(cmd) {
		v, _, err := rc.c.do(timeout, false, cmd, args)
		return v, err
	}
	asking := false
	for attempt := 1; ; attempt++ {
		if asking {
			// ASKING authorizes just the next command, even after TRYAGAIN.
			if _, _, err := rc.c.do(timeout, true, "ASKING", nil); err != nil {
				return nil, err
			}
		}

		v, re, err := rc.c.do(timeout, attempt > 1, cmd, args)
		if re == nil && !IsTryAgain(err) {
			return v, err
		}
		if attempt >= rc.maxAttempts {
			return nil, fmt.Errorf("redisc: too many attempts: %w", err)
		}
		if re == nil {
			time.Sleep(rc.tryAgainDelay)
			continue
		}
		asking = re.Type == "ASK"
		if err := rc.redirect(re); err != nil {
			return nil, err
		}
	}
}

func writableScript(cmd string) bool {
	switch strings.ToUpper(cmd) {
	case "EVAL", "EVALSHA", "FCALL":
		return true
	}
	return false
}

func (rc *retryConn) redirect(re *RedirError) error {
	c := rc.c
	cluster := c.cluster
	c.mu.Lock()
	readOnly, source := c.readOnly, c.boundAddr
	// Never wait for another pool while holding the previous pool's slot.
	cerr := c.closeLocked()
	c.rc, c.boundAddr = nil, ""
	c.mu.Unlock()
	if cerr != nil && cluster.BgError != nil {
		go cluster.BgError(RetryCloseConn, cerr)
	}

	addr := re.Addr
	var conn redis.Conn
	var err error
	if re.Type == "ASK" {
		// The temporary target is not part of the slot mapping.
		readOnly = false
		conn, err = cluster.getConnForAddr(addr, c.forceDial)
	} else {
		// MOVED has updated the slot. If the replica rejected this
		// command for its own slot, retry it on the primary.
		if readOnly {
			cluster.mu.RLock()
			readOnly = !isIn(cluster.mapping[re.NewSlot], source)
			cluster.mu.RUnlock()
		}
		conn, addr, err = cluster.getConnForSlot(re.NewSlot, c.forceDial, readOnly)
	}
	if err != nil {
		return err
	}

	c.mu.Lock()
	c.rc, c.boundAddr, c.readOnly = conn, addr, readOnly
	c.mu.Unlock()
	return nil
}

func (rc *retryConn) Err() error {
	return rc.c.Err()
}

func (rc *retryConn) Close() error {
	return rc.c.Close()
}

func (rc *retryConn) Send(_ string, _ ...interface{}) error {
	return errors.New("redisc: unsupported call to Send")
}

func (rc *retryConn) Receive() (interface{}, error) {
	return nil, errors.New("redisc: unsupported call to Receive")
}

func (rc *retryConn) ReceiveWithTimeout(_ time.Duration) (interface{}, error) {
	return rc.Receive()
}

func (rc *retryConn) Flush() error {
	return errors.New("redisc: unsupported call to Flush")
}

func isIn(list []string, v string) bool {
	for _, vv := range list {
		if v == vv {
			return true
		}
	}
	return false
}
