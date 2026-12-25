package goraphdb

import (
	"net/http"
	"time"
)

// clientConfig holds all configurable settings for a Client.
type clientConfig struct {
	httpClient *http.Client
	timeout    time.Duration
	headers    http.Header
	userAgent  string

	// Raft replication mode options ("" = server default).
	readConsistency string
	writeDurability string

	// binaryQueries requests msgpack Cypher responses and decodes them.
	binaryQueries bool

	// Retry policy.
	maxRetries    int
	retryBackoff  time.Duration
	retryMaxWait  time.Duration
	retryStatuses []int // HTTP status codes that trigger a retry.
}

// defaultConfig returns a sensible default configuration.
func defaultConfig() *clientConfig {
	return &clientConfig{
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 20,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		timeout:       30 * time.Second,
		headers:       make(http.Header),
		userAgent:     "goraphdb-sdk/1.0",
		maxRetries:    0,
		retryBackoff:  100 * time.Millisecond,
		retryMaxWait:  5 * time.Second,
		retryStatuses: []int{502, 503, 504},
	}
}

// Option configures a Client.
type Option func(*clientConfig)

// WithHTTPClient sets a custom *http.Client for all HTTP requests.
// This allows full control over transport, TLS, timeouts, and proxies.
func WithHTTPClient(c *http.Client) Option {
	return func(cfg *clientConfig) {
		cfg.httpClient = c
	}
}

// WithTimeout sets the default timeout for individual requests.
// This is applied as a context deadline when the caller's context has
// no deadline of its own.
func WithTimeout(d time.Duration) Option {
	return func(cfg *clientConfig) {
		cfg.timeout = d
	}
}

// WithHeader adds a custom HTTP header that will be sent with every request.
// Can be called multiple times for different headers.
func WithHeader(key, value string) Option {
	return func(cfg *clientConfig) {
		cfg.headers.Set(key, value)
	}
}

// WithBasicAuth sets HTTP Basic Authentication credentials.
// GoraphDB itself uses tokens (see WithBearerToken); this is for a proxy in
// front of it.
func WithBasicAuth(username, password string) Option {
	return func(cfg *clientConfig) {
		cfg.headers.Set("Authorization", "Basic "+basicAuth(username, password))
	}
}

// WithBearerToken sets the token for a server that runs with -auth-file.
// Use an https:// address, or the token travels unencrypted.
func WithBearerToken(token string) Option {
	return func(cfg *clientConfig) {
		cfg.headers.Set("Authorization", "Bearer "+token)
	}
}

// WithUserAgent sets a custom User-Agent header.
func WithUserAgent(ua string) Option {
	return func(cfg *clientConfig) {
		cfg.userAgent = ua
	}
}

// WithRetry configures automatic retry for transient failures.
// maxRetries is the number of retry attempts (0 = no retries, which is the default).
// backoff is the initial delay between retries (doubled on each attempt).
func WithRetry(maxRetries int, backoff time.Duration) Option {
	return func(cfg *clientConfig) {
		cfg.maxRetries = maxRetries
		cfg.retryBackoff = backoff
	}
}

// WithRetryStatuses sets which HTTP status codes trigger a retry.
// Default: [502, 503, 504].
func WithRetryStatuses(statuses ...int) Option {
	return func(cfg *clientConfig) {
		cfg.retryStatuses = statuses
	}
}

// Read consistency modes for WithReadConsistency (Raft replication mode).
const (
	// ReadLeader: linearizable reads, served by the leader (followers proxy
	// the request). Server default.
	ReadLeader = "leader"
	// ReadYourWrites: any node serves the read after it has applied every
	// write this client made (the client tracks the returned indexes).
	ReadYourWrites = "read-your-writes"
	// ReadStale: any node serves the read immediately.
	ReadStale = "stale"
)

// Write durability modes for WithWriteDurability (Raft replication mode).
const (
	// DurabilityMajority acknowledges a write once a majority stored it.
	DurabilityMajority = "majority"
	// DurabilityAsync acknowledges a write once the leader accepted it; it
	// can be lost if the leader fails right after.
	DurabilityAsync = "async"
)

// WithReadConsistency sets the read consistency for every request of the
// client (X-Graphdb-Read-Consistency).
func WithReadConsistency(mode string) Option {
	return func(cfg *clientConfig) { cfg.readConsistency = mode }
}

// WithWriteDurability sets the write durability for every request of the
// client (X-Graphdb-Write-Durability).
func WithWriteDurability(mode string) Option {
	return func(cfg *clientConfig) { cfg.writeDurability = mode }
}

// WithBinaryQueries makes Query/QueryWithGraph use the compact msgpack
// /api/cypher/binary endpoint by default. The default remains JSON for
// backward compatibility.
func WithBinaryQueries() Option {
	return func(cfg *clientConfig) { cfg.binaryQueries = true }
}
