// Copyright 2026 The Go Language Server Authors. All rights reserved.
// SPDX-License-Identifier: BSD-3-Clause

package jsonrpc2

const (
	initialOutgoingCallSlots = 16
	maxRetainedCallSlots     = 256
	maxCallSlotsCap          = 1 << 30
)

type callSlotState uint8

const (
	slotEmpty callSlotState = iota
	slotLive
	slotTombstone
)

// callSlots stores outstanding generated calls by their numeric JSON-RPC id.
// Outgoing calls only allocate positive numeric ids, so the table avoids
// hashing full ID values and allocating map buckets on the hot path.
//
// The table is open-addressed with linear probing. A removed entry leaves a
// tombstone so lookups behind it remain reachable. When tombstones push load
// past 50%, the table rehashes in place without growing unless live entries
// exceed 25% of capacity, preventing unbounded memory amplification under a
// single long-lived call plus continuous churn. Once all calls drain, oversized
// tables shrink back to initialOutgoingCallSlots.
type callSlots[T any] struct {
	slots []callSlot[T]
	live  int // slots currently holding a value
	used  int // live slots plus tombstones
}

type callSlot[T any] struct {
	val   T
	id    int64
	state callSlotState
}

// outgoingCallSlots is the waiter table used by [conn].
type outgoingCallSlots = callSlots[*waiter]

// Len reports the number of outstanding calls.
func (s *callSlots[T]) Len() int { return s.live }

// Add registers val for id. Outgoing calls only supply generated numeric ids.
func (s *callSlots[T]) Add(id ID, val T) {
	n, ok := id.Number()
	if !ok {
		panic("jsonrpc2: outgoing call id is not numeric")
	}
	if len(s.slots) == 0 {
		s.slots = make([]callSlot[T], initialOutgoingCallSlots)
	} else if s.used >= len(s.slots)/2 {
		size := len(s.slots)
		if s.live >= size/4 {
			if size >= maxCallSlotsCap {
				panic("jsonrpc2: outgoing call table capacity overflow")
			}
			size *= 2
		}
		s.rehash(size)
	}

	mask := len(s.slots) - 1
	idx := int(uint64(n) & uint64(mask))
	tombstone := -1
	for {
		slot := &s.slots[idx]
		switch slot.state {
		case slotEmpty:
			if tombstone >= 0 {
				slot = &s.slots[tombstone]
			} else {
				s.used++
			}
			slot.id = n
			slot.val = val
			slot.state = slotLive
			s.live++
			return
		case slotTombstone:
			if tombstone < 0 {
				tombstone = idx
			}
		case slotLive:
			if slot.id == n {
				panic("jsonrpc2: duplicate outgoing call id")
			}
		}
		idx = (idx + 1) & mask
	}
}

// Take removes and returns the entry for id, if it is still outstanding.
func (s *callSlots[T]) Take(id ID) (T, bool) {
	n, ok := id.Number()
	if !ok {
		var zero T
		return zero, false
	}
	return s.TakeNumber(n)
}

// TakeNumber removes and returns the entry for numeric id n, if it is still
// outstanding.
func (s *callSlots[T]) TakeNumber(n int64) (T, bool) {
	var zero T
	if s.live == 0 || len(s.slots) == 0 {
		return zero, false
	}

	mask := len(s.slots) - 1
	idx := int(uint64(n) & uint64(mask))
	for {
		slot := &s.slots[idx]
		if slot.state == slotEmpty {
			return zero, false
		}
		if slot.state == slotLive && slot.id == n {
			v := slot.val
			slot.id = 0
			slot.val = zero
			slot.state = slotTombstone
			s.live--
			if s.live == 0 {
				s.resetEmpty()
			}
			return v, true
		}
		idx = (idx + 1) & mask
	}
}

// Drain removes every outstanding call and invokes f with its generated id and
// value. It is used when the read goroutine terminates and no response can
// arrive for any remaining call.
func (s *callSlots[T]) Drain(f func(ID, T)) {
	if s.live == 0 {
		return
	}
	for i := range s.slots {
		if s.slots[i].state == slotLive {
			id := NewNumberID(s.slots[i].id)
			val := s.slots[i].val
			s.slots[i] = callSlot[T]{}
			f(id, val)
		} else {
			s.slots[i] = callSlot[T]{}
		}
	}
	s.live = 0
	s.resetEmpty()
}

func (s *callSlots[T]) resetEmpty() {
	if len(s.slots) > maxRetainedCallSlots {
		s.slots = make([]callSlot[T], initialOutgoingCallSlots)
	} else {
		clear(s.slots)
	}
	s.used = 0
}

func (s *callSlots[T]) rehash(size int) {
	old := s.slots
	s.slots = make([]callSlot[T], size)
	s.live = 0
	s.used = 0
	for i := range old {
		if old[i].state == slotLive {
			s.addNumber(old[i].id, old[i].val)
		}
	}
}

func (s *callSlots[T]) addNumber(id int64, val T) {
	mask := len(s.slots) - 1
	idx := int(uint64(id) & uint64(mask))
	for {
		slot := &s.slots[idx]
		if slot.state == slotEmpty {
			slot.id = id
			slot.val = val
			slot.state = slotLive
			s.live++
			s.used++
			return
		}
		idx = (idx + 1) & mask
	}
}
