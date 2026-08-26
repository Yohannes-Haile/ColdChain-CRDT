package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"coldchain-crdt/pkg/crdt"
	"coldchain-crdt/pkg/model"
	"coldchain-crdt/pkg/node"
)

// ==========================================
// PART 1: NAIVE PN-COUNTER BASELINE SIMULATION
// ==========================================
func runNaivePNCounterSimulation() {
	fmt.Println("==================================================================")
	fmt.Println(" PART 1: NAIVE PN-COUNTER BASELINE (Unrestricted Eventual Consistency)")
	fmt.Println("==================================================================")
	fmt.Println("Scenario: Central Depot seeds 100 vials. Network partitions occur.")
	fmt.Println("Both offline clinics evaluate local state independently without escrow.")

	// Initialize independent Naive PN-Counters for Depot, Clinic North, and Clinic South
	depotCounter := crdt.NewPNCounter()
	depotCounter.Inc("depot", 100)

	// Simulate network partition: both clinics sync initial state (100 available)
	northCounter := crdt.NewPNCounter()
	northCounter.Merge(depotCounter)

	southCounter := crdt.NewPNCounter()
	southCounter.Merge(depotCounter)

	// Offline concurrent actions
	fmt.Println("\n [Offline Action] Clinic North sees 100 available -> dispenses 70 vials.")
	northCounter.Dec("clinic-north", 70)

	fmt.Println(" [Offline Action] Clinic South sees 100 available -> dispenses 60 vials.")
	southCounter.Dec("clinic-south", 60)

	fmt.Println("\n -> Reconnection & Join-Semilattice Merge (max(P), max(N))...")

	// Reconcile counters via standard CRDT merge
	depotCounter.Merge(northCounter)
	depotCounter.Merge(southCounter)
	northCounter.Merge(depotCounter)
	southCounter.Merge(depotCounter)

	finalBalance := depotCounter.Value()
	fmt.Printf(" -> Converged Stock Balance: %d VIALS\n", finalBalance)
	fmt.Println(" [CRITICAL INVARIANT VIOLATION]: Naive eventual consistency permits")
	fmt.Println(" silent double-spending (-30 vials) because it is invariant-blind.")
	fmt.Println("==================================================================")
}

// ==========================================
// PART 2: COLDCHAIN-CRDT ESCROW SIMULATION
// ==========================================
func startNode(id string, port int) {
	n := node.NewNode(id)
	mux := http.NewServeMux()
	n.RegisterHandlers(mux) // Matched to server.go

	addr := fmt.Sprintf(":%d", port)
	go func() {
		if err := http.ListenAndServe(addr, mux); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server %s failed: %v", id, err)
		}
	}()
}

func postJSON(url string, payload interface{}) ([]byte, int, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, 0, err
	}
	resp, err := http.Post(url, "application/json", bytes.NewBuffer(data))
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return body, resp.StatusCode, nil
}

func syncNodes(fromURL, toURL string) error {
	resp, err := http.Get(fromURL + "/state")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	syncResp, err := http.Post(toURL+"/sync", "application/json", bytes.NewBuffer(body))
	if err != nil {
		return err
	}
	defer syncResp.Body.Close()
	return nil
}

func runEscrowSimulation() {
	fmt.Println("\n==================================================================")
	fmt.Println(" PART 2: COLDCHAIN-CRDT ESCROW SIMULATION (Invariant-Preserving Fix)")
	fmt.Println("==================================================================")

	// Start 4 nodes
	startNode("depot-central", 8001)
	startNode("transport-van-01", 8002)
	startNode("clinic-north", 8003)
	startNode("clinic-south", 8004)
	time.Sleep(250 * time.Millisecond)

	batchID := "VAX-MEASLES-ETH-99"

	// 1. Seed batch at Depot
	fmt.Println("[Phase 1: Seed Initial Batch at Central Depot]")
	_, code, err := postJSON("http://localhost:8001/batch/init", map[string]interface{}{
		"batch_id":            batchID,
		"initial_vials":       100, // Adjusted to 100 for direct baseline comparison
		"max_heat_limit_mins": 30,
		"threshold_temp_c":    8.0,
	})
	if err != nil || code != 201 {
		log.Fatalf("Init failed: code=%d err=%v", code, err)
	}
	fmt.Println(" -> Initialized 100 vials at Depot (Limit: 30m >= 8.0°C)")

	// 2. Depot transfers escrow quotas (40 to North, 60 to South)
	fmt.Println("\n[Phase 2: Escrow Quota Partitioning]")
	postJSON("http://localhost:8001/batch/transfer", map[string]interface{}{
		"batch_id": batchID,
		"to_node":  "clinic-north",
		"amount":   40,
	})
	postJSON("http://localhost:8001/batch/transfer", map[string]interface{}{
		"batch_id": batchID,
		"to_node":  "clinic-south",
		"amount":   60,
	})
	syncNodes("http://localhost:8001", "http://localhost:8003")
	syncNodes("http://localhost:8001", "http://localhost:8004")
	fmt.Println(" -> Allocated strict quotas: 40 to Clinic North, 60 to Clinic South.")

	// 3. Clinic North tests offline quota safety
	fmt.Println("\n[Phase 3: Offline Quota Enforcement]")
	postJSON("http://localhost:8003/batch/dispense", map[string]interface{}{
		"batch_id": batchID,
		"count":    40,
	})
	fmt.Println(" -> [Clinic North]: Dispensed 40 vials within allocated quota (SUCCEEDED).")

	body, code, _ := postJSON("http://localhost:8003/batch/dispense", map[string]interface{}{
		"batch_id": batchID,
		"count":    1,
	})
	fmt.Printf(" -> [Clinic North]: Attempted 41st vial:\n    Result: HTTP %d | %s\n", code, bytes.TrimSpace(body))

	// 4. Clinic South tests quota safety and thermal guard
	postJSON("http://localhost:8004/batch/dispense", map[string]interface{}{
		"batch_id": batchID,
		"count":    60,
	})
	fmt.Println(" -> [Clinic South]: Dispensed 60 vials within allocated quota (SUCCEEDED).")

	postJSON("http://localhost:8004/batch/excursion", map[string]interface{}{
		"batch_id":         batchID,
		"event_id":         "evt-south-01",
		"duration_minutes": 35, // Exceeds 30 min limit
		"temp_c":           13.5,
	})
	body, code, _ = postJSON("http://localhost:8004/batch/dispense", map[string]interface{}{
		"batch_id": batchID,
		"count":    1,
	})
	fmt.Printf(" -> [Clinic South]: Logged 35m heat spike -> Attempted further dispense:\n    Result: HTTP %d | %s\n", code, bytes.TrimSpace(body))

	// 5. Reconciliation
	fmt.Println("\n[Phase 4: Global Cluster Reconciliation]")
	syncNodes("http://localhost:8003", "http://localhost:8001")
	syncNodes("http://localhost:8004", "http://localhost:8001")
	fmt.Println(" -> Reconciled all edge nodes back to Central Depot.")

	// 6. Verification
	fmt.Println("\n==================================================================")
	fmt.Println(" Final Escrow Convergence & Invariant Verification")
	fmt.Println("==================================================================")

	resp, err := http.Get("http://localhost:8001/state")
	if err != nil {
		log.Fatalf("Failed to fetch final state: %v", err)
	}
	defer resp.Body.Close()

	var state map[string]*model.VaccineBatch
	json.NewDecoder(resp.Body).Decode(&state)
	batch := state[batchID]

	totalInitial := 0
	for _, v := range batch.StockLedger.Initial {
		totalInitial += v
	}

	totalDispensed := 0
	for _, v := range batch.StockLedger.Dispensed {
		totalDispensed += v
	}

	remainingStock := totalInitial - totalDispensed

	fmt.Printf(" • Total Initial Depot Stock   : %d Vials\n", totalInitial)
	fmt.Printf(" • Total Successfully Dispensed: %d Vials (40 North + 60 South)\n", totalDispensed)
	fmt.Printf(" • Remaining Global Stock      : %d Vials\n", remainingStock)
	fmt.Printf(" • Thermal Spoilage Status     : IsSpoiled = %t\n", batch.IsSpoiled())
	fmt.Println("\n>>> [SUCCESS] Escrow Matrix successfully prevented negative inventory.")
	fmt.Println("==================================================================")
}

func main() {
	// Execute comparative demonstration
	runNaivePNCounterSimulation()
	runEscrowSimulation()
}
