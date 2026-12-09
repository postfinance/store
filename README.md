# store

[![Go Report Card](https://goreportcard.com/badge/github.com/postfinance/store)](https://goreportcard.com/report/github.com/postfinance/store)
[![Coverage Status](https://coveralls.io/repos/github/postfinance/store/badge.svg?branch=master)](https://coveralls.io/github/postfinance/store?branch=master)
[![Build](https://github.com/postfinance/store/workflows/build/badge.svg)](https://github.com/postfinance/store/actions)
[![Go Reference](https://pkg.go.dev/badge/github.com/postfinance/store.svg)](https://pkg.go.dev/github.com/postfinance/store)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A small Go abstraction for key/value storage with watch support. Code against the
`store.Backend` interface and swap the implementation without touching your application.

## Features

- Simple `Put`, `Get`, `Del` and `Watch` API with functional options
- Prefix queries, filters, handlers and direct unmarshalling into structs or slices
- TTL and keep-alive support
- Key helpers (`AbsKey`, `RelKey`, `JoinKey`, `SplitKey`, `KeyLeaf`) with a configurable prefix and separator
- Two backends:
  - [`etcd`](etcd): etcd v3 with TLS, authentication and a health check
  - [`hash`](hash): in-memory store, handy for tests and local development

## Install

```bash
go get github.com/postfinance/store
```

## Usage

### etcd

```go
package main

import (
	"log"

	"github.com/postfinance/store"
	"github.com/postfinance/store/etcd"
)

type User struct {
	Name string `json:"name"`
}

func main() {
	b, err := etcd.New(
		etcd.WithEndpoints([]string{"localhost:2379"}),
		etcd.WithPrefix("app"),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer b.Close()

	// Store a value (JSON encoded).
	if _, err := store.Put(b, "users/alice", User{Name: "Alice"}); err != nil {
		log.Fatal(err)
	}

	// Read all users below a prefix.
	entries, err := b.Get("users/", store.WithPrefix())
	if err != nil {
		log.Fatal(err)
	}

	for _, e := range entries {
		log.Printf("%s = %s", e.Key, e.Value)
	}

	// Delete a key.
	if _, err := b.Del("users/alice"); err != nil {
		log.Fatal(err)
	}
}
```

### In-memory (hash)

```go
import "github.com/postfinance/store/hash"

b, err := hash.New(hash.WithPrefix("app"))
```

The in-memory backend implements the same `store.Backend` interface, so it can replace
etcd in unit tests.

### Watching

Implement `store.Watcher` (`BeforeWatch`, `BeforeLoop`, `OnDone`, `OnPut`, `OnDelete`) and
pass it to `Watch`, or use `WatchChan` to receive typed events on a channel.

### Health check

`etcd.Backend.HealthWithContext(ctx, key)` checks every cluster member and returns one `Status` per
endpoint. `Health(key)` is deprecated.

## Documentation

See the [package documentation](https://pkg.go.dev/github.com/postfinance/store) and the
runnable [examples](etcd/etcdv3_example_test.go). Changes are listed in the
[changelog](CHANGELOG.md).

## License

Released under the [MIT License](LICENSE).
