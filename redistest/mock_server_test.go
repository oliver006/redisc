package redistest

import (
	"testing"
	"time"

	"github.com/oliver006/redigo/redis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMockServer(t *testing.T) {
	s := StartMockServer(t, func(cmd string, _ ...string) interface{} {
		return cmd
	})
	defer s.Close()

	c, err := redis.Dial("tcp", s.Addr)
	require.NoError(t, err, "Dial")
	defer c.Close()

	v, err := redis.String(c.Do("ECHO", "a"))
	require.NoError(t, err, "ECHO")
	assert.Equal(t, "ECHO", v, "Should return the command name")
}

func TestMockServerEncodeError(t *testing.T) {
	s := StartMockServer(t, func(cmd string, _ ...string) interface{} {
		if cmd == "BAD" {
			return struct{}{} // unsupported response type
		}
		return "ok"
	})
	defer s.Close()
	for _, cmd := range []string{"BAD", "GOOD"} {
		c, err := redis.Dial("tcp", s.Addr, redis.DialReadTimeout(time.Second))
		require.NoError(t, err)
		v, err := redis.String(c.Do(cmd))
		c.Close()
		if cmd == "BAD" {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			require.Equal(t, "ok", v)
		}
	}
}
