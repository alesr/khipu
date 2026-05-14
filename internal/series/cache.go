package series

import (
	"math/rand/v2"
	"sync"
)

// Cache is a bounded set of series IDs used to skip redundant metadata inserts.
// Random eviction is intentional ReplacingMergeTree handles any re-inserts.
type Cache struct {
	mu       sync.RWMutex
	items    map[ID]struct{}
	keys     []ID // for random eviction
	capacity int
}

func NewCache(capacity int) *Cache {
	if capacity < 0 {
		capacity = 0
	}

	return &Cache{
		items:    make(map[ID]struct{}, capacity),
		keys:     make([]ID, 0, capacity),
		capacity: capacity,
	}
}

func (c *Cache) Contains(id ID) bool {
	c.mu.RLock()
	_, ok := c.items[id]
	c.mu.RUnlock()
	return ok
}

// Add inserts id, evicting a random entry first if at capacity.
func (c *Cache) Add(id ID) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.capacity == 0 {
		return
	}

	if _, ok := c.items[id]; ok {
		return
	}

	if len(c.items) >= c.capacity {
		c.evictLocked()
	}
	c.items[id] = struct{}{}
	c.keys = append(c.keys, id)
}

func (c *Cache) Len() int {
	c.mu.RLock()
	n := len(c.items)
	c.mu.RUnlock()
	return n
}

func (c *Cache) evictLocked() {
	if len(c.keys) == 0 {
		return
	}

	idx := rand.IntN(len(c.keys))
	victim := c.keys[idx]
	delete(c.items, victim)

	// swap with last element and truncate
	last := len(c.keys) - 1
	c.keys[idx] = c.keys[last]
	c.keys = c.keys[:last]
}
