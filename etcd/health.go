package etcd

import (
	"context"
	"fmt"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const dfltTimeout = 10 * time.Second

// Status represents the status of the store
type Status struct {
	Endpoint string `json:"endpoint"`
	Healthy  bool   `json:"healthy"`
	Detail   string `json:"detail"`
}

// Health returns the status of the store.
//
// Deprecated: use HealthWithContext.
func (e *Backend) Health(key string) []Status {
	return e.HealthWithContext(context.Background(), key)
}

// HealthWithContext returns the status of the store. The request timeout is
// applied to each check on top of ctx, so the earlier deadline wins.
// etcd is missing some meaningful documentation
func (e *Backend) HealthWithContext(ctx context.Context, key string) []Status {
	endpoints, err := e.endpointsFromCluster(ctx)
	if err != nil {
		return []Status{{
			Healthy: false,
			Detail:  fmt.Sprintf("could not get members: %v", err),
		}}
	}

	status := make([]Status, len(endpoints))

	var wg sync.WaitGroup

	for i, ep := range endpoints {
		status[i].Endpoint = ep

		wg.Add(1)

		go func(s *Status) {
			defer wg.Done()

			e.checkEndpoint(ctx, s, key)
		}(&status[i])
	}

	wg.Wait()

	return status
}

// checkEndpoint checks a single endpoint without touching the shared client's endpoints.
func (e *Backend) checkEndpoint(ctx context.Context, s *Status, key string) {
	timeout := dfltTimeout
	if e.RequestTimeout > 0 {
		timeout = e.RequestTimeout
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()

	var err error

	if e.config != nil {
		// Use a short-lived client bound to this endpoint only.
		cfg := *e.config
		cfg.Endpoints = []string{s.Endpoint}

		var cli *clientv3.Client

		cli, err = clientv3.New(cfg)
		if err != nil {
			s.Detail = fmt.Sprintf("%s is unhealthy: failed to connect: %v", s.Endpoint, err)
			return
		}

		defer cli.Close()

		// As long as we can get the response without an error, the endpoint is healthy.
		_, err = cli.Get(ctx, e.AbsKey(key))
	} else {
		// A user supplied client has no accessible config (TLS, ...), so query
		// the endpoint through it instead of creating a new client.
		_, err = e.client.Status(ctx, s.Endpoint)
	}

	if err != nil {
		s.Detail = fmt.Sprintf("%s is unhealthy: failed commit proposal: %v", s.Endpoint, err)
		return
	}

	s.Healthy = true
	s.Detail = fmt.Sprintf("%s is healthy: successfully committed proposal: took = %v", s.Endpoint, time.Since(start))
}

func (e *Backend) endpointsFromCluster(ctx context.Context) ([]string, error) {
	if len(e.endpoints) > 0 {
		return e.endpoints, nil
	}

	timeout := dfltTimeout
	if e.RequestTimeout > 0 {
		timeout = e.RequestTimeout
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	membs, err := e.client.MemberList(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch endpoints from etcd cluster member list: %w", err)
	}

	members := []string{}
	for _, m := range membs.Members {
		members = append(members, m.GetClientURLs()...)
	}

	return members, nil
}
