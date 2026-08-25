package crdt

import (
	"errors"
	"sync"
)

var ErrInsufficientQuota = errors.New("cannot dispense: local quota exhausted")

type BoundedCounter struct {
	mu        sync.RWMutex
	NodeID    string                    `json:"-"`                 // Omitted from JSON state hash
	Initial   map[string]int            `json:"initial"`           // Base stock granted at depot
	Allocated map[string]map[string]int `json:"allocated"`         // From -> To -> Count
	Dispensed map[string]int            `json:"dispensed"`         // Node -> Total dispensed
}

func NewBoundedCounter(nodeID string) *BoundedCounter {
	return &BoundedCounter{
		NodeID:    nodeID,
		Initial:   make(map[string]int),
		Allocated: make(map[string]map[string]int),
		Dispensed: make(map[string]int),
	}
}

// Available returns spendable quota for a given node
func (b *BoundedCounter) Available(nodeID string) int {
	b.mu.RLock()
	defer b.mu.RUnlock()

	inflow := b.Initial[nodeID]
	for from := range b.Allocated {
		inflow += b.Allocated[from][nodeID]
	}

	outflow := b.Dispensed[nodeID]
	if toMap, exists := b.Allocated[nodeID]; exists {
		for _, amount := range toMap {
			outflow += amount
		}
	}

	return inflow - outflow
}

// Dispense decrements against local node quota only
func (b *BoundedCounter) Dispense(count int) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	inflow := b.Initial[b.NodeID]
	for from := range b.Allocated {
		inflow += b.Allocated[from][b.NodeID]
	}

	outflow := b.Dispensed[b.NodeID]
	if toMap, exists := b.Allocated[b.NodeID]; exists {
		for _, amount := range toMap {
			outflow += amount
		}
	}

	if (inflow - outflow) < count {
		return ErrInsufficientQuota
	}

	b.Dispensed[b.NodeID] += count
	return nil
}

// TransferQuota moves spendable quota from this node to another (e.g. Depot -> Van -> Clinic)
func (b *BoundedCounter) TransferQuota(toNode string, amount int) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.Allocated[b.NodeID] == nil {
		b.Allocated[b.NodeID] = make(map[string]int)
	}

	available := b.Initial[b.NodeID]
	for from := range b.Allocated {
		available += b.Allocated[from][b.NodeID]
	}
	outflow := b.Dispensed[b.NodeID]
	for _, allocated := range b.Allocated[b.NodeID] {
		outflow += allocated
	}

	if available-outflow < amount {
		return ErrInsufficientQuota
	}

	b.Allocated[b.NodeID][toNode] += amount
	return nil
}

// Merge is state-based, monotonic, and commutative across all matrices
func (b *BoundedCounter) Merge(other *BoundedCounter) {
	if other == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	for k, v := range other.Initial {
		if v > b.Initial[k] {
			b.Initial[k] = v
		}
	}
	for k, v := range other.Dispensed {
		if v > b.Dispensed[k] {
			b.Dispensed[k] = v
		}
	}
	for from, toMap := range other.Allocated {
		if b.Allocated[from] == nil {
			b.Allocated[from] = make(map[string]int)
		}
		for to, amt := range toMap {
			if amt > b.Allocated[from][to] {
				b.Allocated[from][to] = amt
			}
		}
	}
}
