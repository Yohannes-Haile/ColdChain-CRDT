package crdt

import (
	"testing"
)

func TestGSet_Commutativity(t *testing.T) {
	setA := NewGSet()
	setB := NewGSet()

	setA.Add("evt-1", ExcursionEvent{TempC: 12.0, DurationM: 15, LoggedBy: "node-1"})
	setB.Add("evt-2", ExcursionEvent{TempC: 14.5, DurationM: 20, LoggedBy: "node-2"})

	// Merge A into B
	mergedAB := NewGSet()
	mergedAB.Merge(setA)
	mergedAB.Merge(setB)

	// Merge B into A
	mergedBA := NewGSet()
	mergedBA.Merge(setB)
	mergedBA.Merge(setA)

	if mergedAB.TotalExposureMinutes(10.0) != mergedBA.TotalExposureMinutes(10.0) {
		t.Fatalf("GSet merge is not commutative")
	}
}

func TestGSet_Idempotence(t *testing.T) {
	setA := NewGSet()
	setA.Add("evt-1", ExcursionEvent{TempC: 12.0, DurationM: 15, LoggedBy: "node-1"})

	initialMins := setA.TotalExposureMinutes(10.0)

	// Merging identical state must produce no change
	setA.Merge(setA)
	setA.Merge(setA)

	if setA.TotalExposureMinutes(10.0) != initialMins {
		t.Fatalf("GSet merge is not idempotent: expected %d mins, got %d", initialMins, setA.TotalExposureMinutes(10.0))
	}
	if len(setA.Events) != 1 {
		t.Fatalf("Expected 1 event, got %d", len(setA.Events))
	}
}

func TestPNCounter_Convergence(t *testing.T) {
	nodeA := NewPNCounter()
	nodeB := NewPNCounter()

	// Initial allocation at node A
	nodeA.Inc("depot", 100)

	// Sync initial state to node B
	nodeB.Merge(nodeA)

	// Concurrent offline operations
	nodeA.Dec("nodeA", 20)
	nodeB.Dec("nodeB", 35)

	// Bi-directional merge
	nodeA.Merge(nodeB)
	nodeB.Merge(nodeA)

	expected := 45 // 100 - 20 - 35
	if nodeA.Value() != expected || nodeB.Value() != expected {
		t.Fatalf("Expected %d remaining vials, got A=%d, B=%d", expected, nodeA.Value(), nodeB.Value())
	}
}

func TestPNCounter_Idempotence(t *testing.T) {
	counter := NewPNCounter()
	counter.Inc("node-1", 50)
	counter.Dec("node-1", 10)

	valBefore := counter.Value()
	counter.Merge(counter)
	counter.Merge(counter)

	if counter.Value() != valBefore {
		t.Fatalf("PNCounter merge is not idempotent: expected %d, got %d", valBefore, counter.Value())
	}
}

func TestBoundedCounter_QuotaEnforcement(t *testing.T) {
	depot := NewBoundedCounter("depot")
	clinic := NewBoundedCounter("clinic-north")

	// 1. Depot initializes base stock
	depot.Initial["depot"] = 100

	// 2. Depot transfers quota of 30 to clinic
	if err := depot.TransferQuota("clinic-north", 30); err != nil {
		t.Fatalf("Failed to transfer quota: %v", err)
	}

	// 3. Sync allocation matrix to clinic
	clinic.Merge(depot)

	// 4. Clinic dispenses within allowance (allowed)
	if err := clinic.Dispense(25); err != nil {
		t.Fatalf("Expected dispense to succeed, got: %v", err)
	}
	if avail := clinic.Available("clinic-north"); avail != 5 {
		t.Fatalf("Expected 5 remaining available quota, got %d", avail)
	}

	// 5. Clinic attempts to exceed local quota while disconnected (must fail)
	if err := clinic.Dispense(10); err != ErrInsufficientQuota {
		t.Fatalf("Expected ErrInsufficientQuota, got: %v", err)
	}
}

func TestBoundedCounter_Convergence(t *testing.T) {
	depot := NewBoundedCounter("depot")
	van := NewBoundedCounter("van")
	clinic := NewBoundedCounter("clinic")

	// Depot seeds 200 and grants 100 to Van
	depot.Initial["depot"] = 200
	_ = depot.TransferQuota("van", 100)

	// Sync to Van -> Van transfers 40 to Clinic
	van.Merge(depot)
	_ = van.TransferQuota("clinic", 40)

	// Sync to Clinic -> Clinic dispenses 35
	clinic.Merge(van)
	_ = clinic.Dispense(35)

	// Reconcile all nodes
	van.Merge(clinic)
	depot.Merge(van)
	clinic.Merge(depot)
	van.Merge(depot)

	// Check convergence
	if clinic.Available("clinic") != 5 {
		t.Fatalf("Clinic expected 5 available, got %d", clinic.Available("clinic"))
	}
	if van.Available("van") != 60 {
		t.Fatalf("Van expected 60 available, got %d", van.Available("van"))
	}
	if depot.Available("depot") != 100 {
		t.Fatalf("Depot expected 100 available, got %d", depot.Available("depot"))
	}
}
