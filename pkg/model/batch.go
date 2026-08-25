package model

import (
	"coldchain-crdt/pkg/crdt"
	"errors"
)

var ErrBatchSpoiled = errors.New("cannot dispense: batch is thermally compromised")

type VaccineBatch struct {
	BatchID          string               `json:"batch_id"`
	MaxHeatLimitMins int                  `json:"max_heat_limit_mins"`
	ThresholdTempC   float64              `json:"threshold_temp_c"`
	Excursions       *crdt.GSet           `json:"excursions"`
	StockLedger      *crdt.BoundedCounter `json:"stock_ledger"`
}

func NewVaccineBatch(id, nodeID string, maxMins int, thresholdTemp float64) *VaccineBatch {
	return &VaccineBatch{
		BatchID:          id,
		MaxHeatLimitMins: maxMins,
		ThresholdTempC:   thresholdTemp,
		Excursions:       crdt.NewGSet(),
		StockLedger:      crdt.NewBoundedCounter(nodeID),
	}
}

func (b *VaccineBatch) IsSpoiled() bool {
	return b.Excursions.TotalExposureMinutes(b.ThresholdTempC) >= b.MaxHeatLimitMins
}

func (b *VaccineBatch) AvailableQuota(nodeID string) int {
	return b.StockLedger.Available(nodeID)
}

// Dispense enforces thermal safety first, then checks local inventory allowance
func (b *VaccineBatch) Dispense(count int) error {
	if b.IsSpoiled() {
		return ErrBatchSpoiled
	}
	return b.StockLedger.Dispense(count)
}

func (b *VaccineBatch) TransferQuota(toNode string, amount int) error {
	return b.StockLedger.TransferQuota(toNode, amount)
}

func (b *VaccineBatch) Merge(other *VaccineBatch) {
	if other == nil || b.BatchID != other.BatchID {
		return
	}
	b.Excursions.Merge(other.Excursions)
	b.StockLedger.Merge(other.StockLedger)
}
