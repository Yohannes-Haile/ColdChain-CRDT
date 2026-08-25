package node

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"coldchain-crdt/pkg/crdt"
	"coldchain-crdt/pkg/model"
)

type Node struct {
	ID      string                         `json:"id"`
	Batches map[string]*model.VaccineBatch `json:"batches"`
	mu      sync.RWMutex
}

func NewNode(id string) *Node {
	return &Node{
		ID:      id,
		Batches: make(map[string]*model.VaccineBatch),
	}
}

func (n *Node) RegisterHandlers(mux *http.ServeMux) {
	mux.HandleFunc("/batch/init", n.handleInit)
	mux.HandleFunc("/batch/dispense", n.handleDispense)
	mux.HandleFunc("/batch/excursion", n.handleExcursion)
	mux.HandleFunc("/batch/transfer", n.handleTransfer)
	mux.HandleFunc("/sync", n.handleSync)
	mux.HandleFunc("/state", n.handleState)
	mux.HandleFunc("/state/hash", n.handleStateHash)
}

func (n *Node) handleInit(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		BatchID          string  `json:"batch_id"`
		InitialVials     int     `json:"initial_vials"`
		MaxHeatLimitMins int     `json:"max_heat_limit_mins"`
		ThresholdTempC   float64 `json:"threshold_temp_c"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	batch := model.NewVaccineBatch(req.BatchID, n.ID, req.MaxHeatLimitMins, req.ThresholdTempC)
	batch.StockLedger.Initial[n.ID] = req.InitialVials
	n.Batches[req.BatchID] = batch

	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(batch)
}

func (n *Node) handleDispense(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		BatchID string `json:"batch_id"`
		Count   int    `json:"count"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	batch, exists := n.Batches[req.BatchID]
	if !exists {
		http.Error(w, "Batch not found", http.StatusNotFound)
		return
	}

	if err := batch.Dispense(req.Count); err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}

	json.NewEncoder(w).Encode(batch)
}

func (n *Node) handleExcursion(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		BatchID         string  `json:"batch_id"`
		EventID         string  `json:"event_id"`
		DurationMinutes int     `json:"duration_minutes"`
		TempC           float64 `json:"temp_c"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	batch, exists := n.Batches[req.BatchID]
	if !exists {
		http.Error(w, "Batch not found", http.StatusNotFound)
		return
	}

	batch.Excursions.Add(req.EventID, crdt.ExcursionEvent{
		Timestamp: time.Now().Unix(),
		DurationM: req.DurationMinutes,
		TempC:     req.TempC,
		LoggedBy:  n.ID,
	})

	json.NewEncoder(w).Encode(batch)
}

func (n *Node) handleTransfer(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		BatchID string `json:"batch_id"`
		ToNode  string `json:"to_node"`
		Amount  int    `json:"amount"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	batch, exists := n.Batches[req.BatchID]
	if !exists {
		http.Error(w, "Batch not found", http.StatusNotFound)
		return
	}

	if err := batch.TransferQuota(req.ToNode, req.Amount); err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}

	json.NewEncoder(w).Encode(batch)
}

func (n *Node) handleSync(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var remoteBatches map[string]*model.VaccineBatch
	if err := json.NewDecoder(r.Body).Decode(&remoteBatches); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	for id, remoteBatch := range remoteBatches {
		if localBatch, exists := n.Batches[id]; exists {
			localBatch.Merge(remoteBatch)
		} else {
			cloned := model.NewVaccineBatch(remoteBatch.BatchID, n.ID, remoteBatch.MaxHeatLimitMins, remoteBatch.ThresholdTempC)
			cloned.Merge(remoteBatch)
			n.Batches[id] = cloned
		}
	}

	json.NewEncoder(w).Encode(n.Batches)
}

func (n *Node) handleState(w http.ResponseWriter, r *http.Request) {
	n.mu.RLock()
	defer n.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(n.Batches)
}

func (n *Node) handleStateHash(w http.ResponseWriter, r *http.Request) {
	n.mu.RLock()
	defer n.mu.RUnlock()

	data, err := json.Marshal(n.Batches)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	hash := sha256.Sum256(data)
	w.Header().Set("Content-Type", "text/plain")
	w.Write([]byte(hex.EncodeToString(hash[:])))
}
