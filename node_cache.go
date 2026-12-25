package graphdb

import (
	"sync"
)

// nodeCache is a sharded, byte-budgeted LRU cache for hot Node objects.
// It reduces bbolt B-tree lookups and msgpack decoding for frequently
// accessed nodes. Each shard has its own mutex for minimal contention.
//
// Eviction is driven by estimated memory usage, not entry count:
// nodes with large property maps consume proportionally more budget,
// giving predictable memory footprint regardless of node sizes.
//
// Cache entries store deep copies of Node objects so mutations to the
// returned value do not corrupt the cache.
type nodeCache struct {
	shards    []cacheShard
	shardMask uint64
	budget    int64 // total budget in bytes across all shards
}

// cacheShard is a single LRU shard protected by its own mutex.
type cacheShard struct {
	mu         sync.Mutex
	items      map[NodeID]*lruEntry
	head       *lruEntry // most recently used
	tail       *lruEntry // least recently used
	budget     int64     // per-shard byte budget
	totalBytes int64     // current estimated bytes used
	hits       uint64
	misses     uint64
}

// lruEntry is a doubly-linked list node in the LRU chain.
type lruEntry struct {
	key       NodeID
	node      *Node
	sizeBytes int64 // estimated memory footprint of this entry
	prev      *lruEntry
	next      *lruEntry
}

const cacheShardCount = 16

// newNodeCache creates a new sharded LRU cache with the given byte budget.
// If budget <= 0, the cache is a no-op (all methods are safe to call).
func newNodeCache(budget int64) *nodeCache {
	nc := &nodeCache{
		shards:    make([]cacheShard, cacheShardCount),
		shardMask: uint64(cacheShardCount - 1),
		budget:    budget,
	}
	perShard := budget / cacheShardCount
	if perShard < 1 {
		perShard = 1
	}
	for i := range nc.shards {
		nc.shards[i] = cacheShard{
			items:  make(map[NodeID]*lruEntry),
			budget: perShard,
		}
	}
	return nc
}

// shard returns the cache shard for the given node ID.
func (nc *nodeCache) shard(id NodeID) *cacheShard {
	return &nc.shards[uint64(id)&nc.shardMask]
}

// peek retrieves the cached Node without copying it. Callers must treat the
// returned Node (including Props/Labels) as immutable and must not expose it
// to external callers; Get remains the safe deep-copy accessor.
func (nc *nodeCache) peek(id NodeID) *Node {
	if nc.budget <= 0 {
		return nil
	}
	s := nc.shard(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.items[id]
	if !ok {
		return nil
	}
	s.moveToFront(entry)
	return entry.node
}

// Get retrieves a node from the cache. Returns nil if not found or if
// the cache is disabled (budget <= 0). The returned Node is a deep copy.
func (nc *nodeCache) Get(id NodeID) *Node {
	if nc.budget <= 0 {
		return nil
	}
	s := nc.shard(id)
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.items[id]
	if !ok {
		s.misses++
		return nil
	}
	s.hits++
	s.moveToFront(entry)
	return copyNode(entry.node)
}

// HitsMisses returns how many lookups the cache answered and did not answer.
func (nc *nodeCache) HitsMisses() (hits, misses uint64) {
	for i := range nc.shards {
		s := &nc.shards[i]
		s.mu.Lock()
		hits += s.hits
		misses += s.misses
		s.mu.Unlock()
	}
	return hits, misses
}

// Put adds or updates a node in the cache. The node is deep-copied before
// storage so external mutations don't corrupt the cache.
func (nc *nodeCache) Put(node *Node) {
	if nc.budget <= 0 || node == nil {
		return
	}
	s := nc.shard(node.ID)
	s.mu.Lock()
	defer s.mu.Unlock()

	copied := copyNode(node)
	size := estimateNodeBytes(copied)

	if entry, ok := s.items[node.ID]; ok {
		// Update existing entry — adjust byte accounting.
		s.totalBytes += size - entry.sizeBytes
		entry.node = copied
		entry.sizeBytes = size
		s.moveToFront(entry)
		s.evictUntilBudget()
		return
	}

	// Insert new entry.
	entry := &lruEntry{key: node.ID, node: copied, sizeBytes: size}
	s.items[node.ID] = entry
	s.pushFront(entry)
	s.totalBytes += size

	// Evict LRU entries until within budget.
	s.evictUntilBudget()
}

// Invalidate removes a node from the cache.
func (nc *nodeCache) Invalidate(id NodeID) {
	if nc.budget <= 0 {
		return
	}
	s := nc.shard(id)
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.items[id]
	if !ok {
		return
	}
	s.totalBytes -= entry.sizeBytes
	s.removeEntry(entry)
	delete(s.items, id)
}

// Purge removes every entry.
func (nc *nodeCache) Purge() {
	for i := range nc.shards {
		s := &nc.shards[i]
		s.mu.Lock()
		s.items = make(map[NodeID]*lruEntry)
		s.head, s.tail = nil, nil
		s.totalBytes = 0
		s.mu.Unlock()
	}
}

// Len returns the total number of cached entries.
func (nc *nodeCache) Len() int {
	if nc.budget <= 0 {
		return 0
	}
	total := 0
	for i := range nc.shards {
		nc.shards[i].mu.Lock()
		total += len(nc.shards[i].items)
		nc.shards[i].mu.Unlock()
	}
	return total
}

// TotalBytes returns the total estimated bytes used across all shards.
func (nc *nodeCache) TotalBytes() int64 {
	if nc.budget <= 0 {
		return 0
	}
	var total int64
	for i := range nc.shards {
		nc.shards[i].mu.Lock()
		total += nc.shards[i].totalBytes
		nc.shards[i].mu.Unlock()
	}
	return total
}

// BudgetBytes returns the total byte budget across all shards.
func (nc *nodeCache) BudgetBytes() int64 {
	return nc.budget
}

// ---------------------------------------------------------------------------
// LRU doubly-linked list operations (caller must hold shard lock)
// ---------------------------------------------------------------------------

func (s *cacheShard) moveToFront(e *lruEntry) {
	if s.head == e {
		return
	}
	s.removeEntry(e)
	s.pushFront(e)
}

func (s *cacheShard) pushFront(e *lruEntry) {
	e.prev = nil
	e.next = s.head
	if s.head != nil {
		s.head.prev = e
	}
	s.head = e
	if s.tail == nil {
		s.tail = e
	}
}

func (s *cacheShard) removeEntry(e *lruEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		s.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		s.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (s *cacheShard) evictUntilBudget() {
	for s.totalBytes > s.budget && s.tail != nil {
		victim := s.tail
		s.removeEntry(victim)
		s.totalBytes -= victim.sizeBytes
		delete(s.items, victim.key)
	}
}

// ---------------------------------------------------------------------------
// Size estimation
// ---------------------------------------------------------------------------

// The estimates follow the Go runtime (1.24+): what a value needs, rounded up
// to the allocator's size classes, because the budget limits real memory.
// TestNodeCacheStaysInBudget compares them with the heap.
const (
	nodeBytes  = 48 // Node, rounded up
	entryBytes = 48 // lruEntry, rounded up
	// indexBytes is the average per entry of cacheShard.items: 16 bytes for key
	// and pointer and 1 of control data, in tables that are 44-88% full.
	indexBytes = 28

	mapHeader = 48
	mapSlot   = 32 + 1 // string key, interface value, control byte
)

// allocBytes rounds n up to roughly what the allocator uses for it.
func allocBytes(n int) int64 {
	switch {
	case n == 0:
		return 0
	case n <= 8:
		return 8
	case n <= 128:
		return int64(n+15) &^ 15
	default:
		return int64(n+n/16+31) &^ 31
	}
}

// mapBytes returns the size of a map[string]any with n entries, without what
// the keys and values point to.
func mapBytes(n int) int64 {
	if n == 0 {
		return mapHeader
	}
	slots := 8 // up to 8 entries are one group; then tables that are 7/8 full
	for n > 8 && slots*7/8 < n {
		slots *= 2
	}
	return mapHeader + allocBytes(slots*mapSlot)
}

// estimateNodeBytes returns the approximate heap footprint of a cached Node
// with its place in the cache.
func estimateNodeBytes(n *Node) int64 {
	size := int64(nodeBytes + entryBytes + indexBytes)
	if len(n.Labels) > 0 {
		size += allocBytes(16 * len(n.Labels))
		for _, l := range n.Labels {
			size += allocBytes(len(l))
		}
	}
	if n.Props != nil {
		size += estimateMapBytes(n.Props)
	}
	return size
}

func estimateMapBytes(m map[string]any) int64 {
	size := mapBytes(len(m))
	for k, v := range m {
		size += allocBytes(len(k)) + estimateValueBytes(v)
	}
	return size
}

// estimateValueBytes returns what a property value needs besides the interface
// that holds it.
func estimateValueBytes(v any) int64 {
	switch val := v.(type) {
	case nil, bool:
		return 0
	case string:
		return 16 + allocBytes(len(val))
	case []byte:
		return 32 + allocBytes(len(val))
	case []any:
		size := 32 + allocBytes(16*len(val))
		for _, e := range val {
			size += estimateValueBytes(e)
		}
		return size
	case map[string]any:
		return estimateMapBytes(val)
	default:
		return 8 // numbers
	}
}

// ---------------------------------------------------------------------------
// Deep-copy helpers
// ---------------------------------------------------------------------------

// copyNode returns a deep copy of a Node so cache entries are isolated.
func copyNode(n *Node) *Node {
	if n == nil {
		return nil
	}
	cp := &Node{ID: n.ID}

	if n.Labels != nil {
		cp.Labels = make([]string, len(n.Labels))
		copy(cp.Labels, n.Labels)
	}

	if n.Props != nil {
		cp.Props = make(Props, len(n.Props))
		for k, v := range n.Props {
			cp.Props[k] = v
		}
	}

	return cp
}
