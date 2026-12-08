module github.com/EyJunge1/go-memcached/memcachedotel

go 1.26.0

replace github.com/EyJunge1/go-memcached/memcached => ../memcached

// replace => ../memcached keeps local development/CI on the tree; published
// module consumers resolve the SemVer require below.
require (
	github.com/EyJunge1/go-memcached/memcached v0.3.0
	go.opentelemetry.io/otel v1.48.0
	go.opentelemetry.io/otel/metric v1.48.0
	go.opentelemetry.io/otel/sdk/metric v1.48.0
	go.opentelemetry.io/otel/trace v1.48.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/zeebo/xxh3 v1.1.1-0.20261204233456-3cb739cd10fe // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/otel/log v1.48.0 // indirect
	go.opentelemetry.io/otel/sdk v1.48.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
)
