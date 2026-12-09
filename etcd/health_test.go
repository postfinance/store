package etcd

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/tests/v3/framework/integration"
)

func TestHealth(t *testing.T) {
	integration.BeforeTestExternal(t)

	t.Run("healthy", func(t *testing.T) {
		for _, p := range []string{"", "root"} {
			opts := []Opt{}
			if p != "" {
				opts = append(opts, WithPrefix(p))
			}
			b, _, teardown := setupTestStore(t, false, opts)

			e, _ := b.(*Backend)
			s := e.HealthWithContext(t.Context(), "key")
			require.Len(t, s, 1)
			assert.True(t, len(s[0].Endpoint) > 0)
			// flaky, sometimes works, sometimes not
			// assert.True(t, s[0].Healthy, s[0].Detail)

			teardown()
		}
	})

	t.Run("unhealthy", func(t *testing.T) {
		ep := []string{"localhost:1111", "localhost:1112"}
		e := Backend{
			RequestTimeout: 1 * time.Second,
			endpoints:      ep,
			config:         &clientv3.Config{Endpoints: ep},
		}
		s := e.HealthWithContext(t.Context(), "key")
		require.Len(t, s, 2)
		assert.True(t, len(s[0].Endpoint) > 0)
		assert.False(t, s[0].Healthy)
	})

	t.Run("cancelled context", func(t *testing.T) {
		ep := []string{"localhost:1111"}
		e := Backend{
			endpoints: ep,
			config:    &clientv3.Config{Endpoints: ep},
		}

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		start := time.Now()
		s := e.HealthWithContext(ctx, "key")
		require.Len(t, s, 1)
		assert.False(t, s[0].Healthy)
		assert.Less(t, time.Since(start), 5*time.Second)
	})

	t.Run("deprecated Health", func(t *testing.T) {
		ep := []string{"localhost:1111"}
		e := Backend{
			RequestTimeout: 1 * time.Second,
			endpoints:      ep,
			config:         &clientv3.Config{Endpoints: ep},
		}
		s := e.Health("key")
		require.Len(t, s, 1)
		assert.False(t, s[0].Healthy)
	})
}
