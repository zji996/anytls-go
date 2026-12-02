package main

import (
	"container/list"
	"crypto/sha256"
	"sync"
)

type digest = [sha256.Size]byte
type digest16 = [16]byte

func digestKey(d digest) digest16 {
	var k digest16
	copy(k[:], d[:])
	return k
}

func sha(b []byte) digest { return sha256.Sum256(b) }

func sha16(b []byte) digest16 { return digestKey(sha256.Sum256(b)) }

// Chunk claim states returned by lru.claimBatch.
const (
	chunkLiteral uint8 = iota // newly claimed; caller must send literal and settle
	chunkInFrame              // repeat of an earlier literal in the same frame; ref only, not recipe-eligible
	chunkHeld                 // confirmed held by the decoder; ref or recipe-eligible
)

// defaultRecipeBytes caps the recipe LRU on both encoder and decoder. At ~32
// chunks (~512 B + 128 B entry overhead) per recipe, 8 MiB covers roughly 4 GiB
// of chunk history.
const (
	defaultRecipeBytes = 8 << 20
	recipeEntryBytes   = 128 // recipeEntry/lruEntry struct, list.Element, map slot
)

// lru is a byte-bounded LRU keyed by 128-bit truncated SHA-256 digests. The
// encoder keeps sizes only (value nil); the decoder keeps the chunk bytes.
type lru struct {
	mu       sync.Mutex
	capacity int64
	used     int64
	order    *list.List
	items    map[digest16]*list.Element
}

type lruEntry struct {
	key   digest16
	size  int64
	value []byte
	// Encoder only: frames carrying the chunk that have no answer yet, and
	// whether the decoder has read one of them.
	pending int32
	held    bool
}

func newLRU(capacity int64) *lru {
	return &lru{capacity: capacity, order: list.New(), items: make(map[digest16]*list.Element)}
}

// put records key; value may be nil when only presence matters.
func (c *lru) put(key digest16, size int, value []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.order.MoveToFront(el)
		return
	}
	c.addLocked(&lruEntry{key: key, size: int64(size), value: value})
}

// claim is the encoder's single-key lookup: it reports whether the decoder
// holds key. Otherwise one more frame is about to carry the entry, until settle.
func (c *lru) claim(key digest16, size int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.claimLocked(key, size)
}

func (c *lru) claimLocked(key digest16, size int) bool {
	if el, ok := c.items[key]; ok {
		c.order.MoveToFront(el)
		entry := el.Value.(*lruEntry)
		if entry.held {
			return true
		}
		entry.pending++
		return false
	}
	c.addLocked(&lruEntry{key: key, size: int64(size), pending: 1})
	return false
}

// claimBatch claims all keys for one frame under a single lock acquisition.
// states must have len(states) == len(keys). It returns the keys that were
// claimed as literals (to be passed to settle). Repeats of a literal earlier in
// the same frame are marked chunkInFrame without double-incrementing pending.
func (c *lru) claimBatch(keys []digest16, sizes []int, states []uint8) []digest16 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var inFrame map[digest16]struct{}
	var lits []digest16
	for i, key := range keys {
		if inFrame != nil {
			if _, dup := inFrame[key]; dup {
				states[i] = chunkInFrame
				continue
			}
		}
		if c.claimLocked(key, sizes[i]) {
			states[i] = chunkHeld
			continue
		}
		if inFrame == nil {
			inFrame = make(map[digest16]struct{})
		}
		inFrame[key] = struct{}{}
		states[i] = chunkLiteral
		lits = append(lits, key)
	}
	return lits
}

// settle ends a frame's claims. Read by the decoder, its entries are held;
// otherwise each is dropped unless held already or still in another frame.
func (c *lru) settle(keys []digest16, read bool) {
	if len(keys) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, key := range keys {
		el, ok := c.items[key]
		if !ok {
			continue
		}
		entry := el.Value.(*lruEntry)
		if entry.pending > 0 {
			entry.pending--
		}
		if read {
			entry.held = true
		} else if !entry.held && entry.pending == 0 {
			c.removeLocked(el)
		}
	}
}

func (c *lru) addLocked(entry *lruEntry) {
	c.items[entry.key] = c.order.PushFront(entry)
	c.used += entry.size
	for c.used > c.capacity {
		last := c.order.Back()
		if last == nil {
			break
		}
		c.removeLocked(last)
	}
}

// get returns (value, true) and refreshes the entry when present.
func (c *lru) get(key digest16) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		return nil, false
	}
	c.order.MoveToFront(el)
	return el.Value.(*lruEntry).value, true
}

func (c *lru) remove(key digest16) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.removeLocked(el)
	}
}

func (c *lru) removeLocked(el *list.Element) {
	entry := el.Value.(*lruEntry)
	c.used -= entry.size
	c.order.Remove(el)
	delete(c.items, entry.key)
}

func (c *lru) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.order.Init()
	c.items = make(map[digest16]*list.Element)
	c.used = 0
}

func (c *lru) stats() (entries int, used int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items), c.used
}

// recipeLRU is a byte-bounded decoder-side cache of EDG2 recipes. It stores
// only the chunk digest list (never chunk payload bytes), bounded by the total
// digest bytes held.
type recipeLRU struct {
	mu       sync.Mutex
	capacity int64
	used     int64
	order    *list.List
	items    map[digest16]*list.Element
}

type recipeEntry struct {
	key    digest16
	size   int64
	hashes []digest16
}

func newRecipeLRU(capacity int64) *recipeLRU {
	return &recipeLRU{capacity: capacity, order: list.New(), items: make(map[digest16]*list.Element)}
}

func (c *recipeLRU) put(key digest16, hashes []digest16) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.order.MoveToFront(el)
		return
	}
	entry := &recipeEntry{
		key:    key,
		size:   int64(recipeEntryBytes + len(hashes)*len(digest16{})),
		hashes: hashes,
	}
	c.items[key] = c.order.PushFront(entry)
	c.used += entry.size
	for c.used > c.capacity {
		last := c.order.Back()
		if last == nil {
			break
		}
		c.removeLocked(last)
	}
}

func (c *recipeLRU) get(key digest16) ([]digest16, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		return nil, false
	}
	c.order.MoveToFront(el)
	return el.Value.(*recipeEntry).hashes, true
}

func (c *recipeLRU) remove(key digest16) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.removeLocked(el)
	}
}

func (c *recipeLRU) removeLocked(el *list.Element) {
	entry := el.Value.(*recipeEntry)
	c.used -= entry.size
	c.order.Remove(el)
	delete(c.items, entry.key)
}

func (c *recipeLRU) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.order.Init()
	c.items = make(map[digest16]*list.Element)
	c.used = 0
}

func (c *recipeLRU) stats() (entries int, used int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items), c.used
}
