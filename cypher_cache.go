package graphdb

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

// ---------------------------------------------------------------------------
// Query Plan Cache — avoids re-parsing identical Cypher query strings.
//
// The cache is a bounded LRU keyed by query string. When the cache is full,
// the least-recently-used entry is evicted. Default capacity: 10,000 entries.
//
// Public API:
//
//	pq, err := db.PrepareCypher("MATCH (n {name: $name}) RETURN n")
//	result, err := db.ExecutePrepared(pq)
//	result, err := db.ExecutePreparedWithParams(pq, map[string]any{"name": "Alice"})
//
// db.Cypher() also benefits automatically — it checks the cache first.
// ---------------------------------------------------------------------------

// PreparedQuery is a pre-parsed Cypher query that can be executed
// repeatedly without re-parsing.  Thread-safe and immutable once created.
type PreparedQuery struct {
	raw    string        // original query string (for debugging / cache key)
	parsed *parsedCypher // parsed statement — never mutated after creation
}

// String returns the original query string.
func (pq *PreparedQuery) String() string { return pq.raw }

// CacheStats holds query cache statistics for observability.
type CacheStats struct {
	Entries  int    `json:"entries"`  // current number of cached ASTs
	Capacity int    `json:"capacity"` // max entries before eviction
	Hits     uint64 `json:"hits"`     // total cache hits
	Misses   uint64 `json:"misses"`   // total cache misses
}

const defaultQueryCacheCapacity = 10_000

// queryCache is a bounded LRU cache keyed by query string.
// Reads use a lock-free sync.Map fast path; the mutex-guarded LRU is only
// touched on cache misses/inserts/evictions so concurrent queries do not
// contend on a single cache lock.
type queryCache struct {
	mu       sync.Mutex
	items    map[string]*queryCacheEntry
	head     *queryCacheEntry // most recently used
	tail     *queryCacheEntry // least recently used
	capacity int
	hits     atomic.Uint64
	misses   atomic.Uint64
	fast     sync.Map // map[string]*parsedCypher
}

type queryCacheEntry struct {
	key    string
	parsed *parsedCypher
	prev   *queryCacheEntry
	next   *queryCacheEntry
}

func newQueryCache(capacity int) queryCache {
	if capacity <= 0 {
		capacity = defaultQueryCacheCapacity
	}
	return queryCache{
		items:    make(map[string]*queryCacheEntry, capacity),
		capacity: capacity,
	}
}

// get returns the cached statement for the query string, or nil.
func (c *queryCache) get(query string) *parsedCypher {
	if v, ok := c.fast.Load(query); ok {
		c.hits.Add(1)
		return v.(*parsedCypher)
	}
	return c.getSlow(query)
}

func (c *queryCache) getSlow(query string) *parsedCypher {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.items[query]
	if !ok {
		c.misses.Add(1)
		return nil
	}
	c.hits.Add(1)
	c.moveToFront(entry)
	return entry.parsed
}

// put stores a statement in the cache, evicting the LRU entry if full.
func (c *queryCache) put(query string, parsed *parsedCypher) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.fast.Store(query, parsed)
	if entry, ok := c.items[query]; ok {
		entry.parsed = parsed
		c.moveToFront(entry)
		return
	}

	entry := &queryCacheEntry{key: query, parsed: parsed}
	c.items[query] = entry
	c.pushFront(entry)

	if len(c.items) > c.capacity {
		c.evictLRU()
	}
}

// stats returns current cache statistics.
func (c *queryCache) stats() CacheStats {
	c.mu.Lock()
	n := len(c.items)
	cap := c.capacity
	c.mu.Unlock()
	return CacheStats{
		Entries:  n,
		Capacity: cap,
		Hits:     c.hits.Load(),
		Misses:   c.misses.Load(),
	}
}

func (c *queryCache) moveToFront(e *queryCacheEntry) {
	if c.head == e {
		return
	}
	c.removeEntry(e)
	c.pushFront(e)
}

func (c *queryCache) pushFront(e *queryCacheEntry) {
	e.prev = nil
	e.next = c.head
	if c.head != nil {
		c.head.prev = e
	}
	c.head = e
	if c.tail == nil {
		c.tail = e
	}
}

func (c *queryCache) removeEntry(e *queryCacheEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		c.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		c.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (c *queryCache) evictLRU() {
	if c.tail == nil {
		return
	}
	victim := c.tail
	c.removeEntry(victim)
	delete(c.items, victim.key)
	c.fast.Delete(victim.key)
}

// parseCached returns the parsed form of query, parsing and caching it on
// first use. The result is shared and must not be modified; bind it to
// parameters with parsedCypher.bind.
func (db *DB) parseCached(query string) (*parsedCypher, error) {
	if parsed := db.cache.get(query); parsed != nil {
		return parsed, nil
	}
	parsed, err := parseCypher(query)
	if err != nil {
		db.metrics.ParseErrors.Add(1)
		return nil, err
	}
	parsed.stat = db.qstats.entry(parsed.shape, parsed.kind)
	db.cache.put(query, parsed)
	return parsed, nil
}

// PrepareCypher parses a Cypher query string (read or write) and returns a
// PreparedQuery that can be executed many times without re-parsing.
// The result is also cached so that future db.Cypher() calls with the same
// string benefit automatically.
//
// Safe for concurrent use.
func (db *DB) PrepareCypher(query string) (*PreparedQuery, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}
	parsed, err := db.parseCached(query)
	if err != nil {
		return nil, err
	}
	return &PreparedQuery{raw: query, parsed: parsed}, nil
}

// ExecutePrepared executes a previously prepared Cypher query that has no
// parameters. Accepts a context.Context for timeout/cancellation.
// Safe for concurrent use.
func (db *DB) ExecutePrepared(ctx context.Context, pq *PreparedQuery) (*CypherResult, error) {
	return db.ExecutePreparedWithParams(ctx, pq, nil)
}

// ExecutePreparedWithParams executes a prepared query with parameter substitution.
// Accepts a context.Context for timeout/cancellation.
// Safe for concurrent use.
func (db *DB) ExecutePreparedWithParams(ctx context.Context, pq *PreparedQuery, params map[string]any) (*CypherResult, error) {
	if db.isClosed() {
		return nil, fmt.Errorf("graphdb: database is closed")
	}
	return safeExecuteResult(func() (*CypherResult, error) {
		ctx, cancel := db.governor.wrapContext(ctx)
		defer cancel()
		return db.runParsed(ctx, pq.raw, pq.parsed, params)
	})
}

// QueryCacheStats returns statistics about the query plan cache.
func (db *DB) QueryCacheStats() CacheStats {
	return db.cache.stats()
}
