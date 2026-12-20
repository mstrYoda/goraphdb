package graphdb

import (
	"sync"
	"sync/atomic"
)

// lookupCache caches index lookup results (unique and secondary equality)
// for one read epoch. Any committed write bumps DB.readEpoch, so the next
// reader lazily switches to a fresh cache instead of requiring per-write
// invalidation of individual entries. Cache size is bounded per epoch.
type lookupCache struct {
	epoch   uint64
	entries sync.Map // lookupCacheKey -> lookupCacheEntry
	count   atomic.Int64
}

const lookupCacheMaxEntries = 4096

type lookupCacheKey struct {
	kind  uint8 // 0 = unique constraint, 1 = secondary property equality
	label string
	prop  string
	value string
}

type lookupCacheEntry struct {
	single NodeID   // unique lookup result (0 = not found)
	ids    []NodeID // secondary index result IDs (nil = no matches)
}

func (db *DB) bumpReadEpoch() {
	db.readEpoch.Add(1)
}

func (db *DB) lookupCacheForRead() (*lookupCache, uint64) {
	for {
		epoch := db.readEpoch.Load()
		c := db.lookupCache.Load()
		if c != nil && c.epoch == epoch {
			return c, epoch
		}
		next := &lookupCache{epoch: epoch}
		if db.lookupCache.CompareAndSwap(c, next) {
			return next, epoch
		}
	}
}

func (c *lookupCache) get(key lookupCacheKey) (lookupCacheEntry, bool) {
	v, ok := c.entries.Load(key)
	if !ok {
		return lookupCacheEntry{}, false
	}
	return v.(lookupCacheEntry), true
}

func (c *lookupCache) put(key lookupCacheKey, entry lookupCacheEntry) {
	if c.count.Load() >= lookupCacheMaxEntries {
		return
	}
	if _, loaded := c.entries.LoadOrStore(key, entry); !loaded {
		c.count.Add(1)
	}
}

func (db *DB) resolveCachedNodeIDs(ids []NodeID, shared bool) []*Node {
	if len(ids) == 0 {
		return nil
	}
	nodes := make([]*Node, 0, len(ids))
	for _, id := range ids {
		var n *Node
		var err error
		if shared {
			n = db.ncache.peek(id)
			if n == nil {
				n, err = db.getNodeShared(id)
			}
		} else {
			n = db.ncache.Get(id)
			if n == nil {
				n, err = db.getNode(id)
			}
		}
		if err == nil && n != nil {
			nodes = append(nodes, n)
		}
	}
	return nodes
}
