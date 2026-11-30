// inventory.go caches state-directory and catalog-snapshot gauges for /metrics.
// Values are refreshed on the scheduler loop, never inside a scrape.
package observability

import (
	"sync"
	"time"
)

// InventoryKinds is the closed kind label set for state_directory_* series.
var InventoryKinds = []string{"staging", "journal", "catalog", "other"}

// Inventory holds the last successful inventory samples plus error counters.
type Inventory struct {
	mu               sync.Mutex
	stateBytes       map[string]float64
	stateObjects     map[string]float64
	stateLastSuccess float64
	stateErrors      float64
	catalogBytes     float64
	catalogObjects   float64
	catalogSuccess   float64
	catalogErrors    float64
}

// NewInventory publishes zeros for every series until the first successful pass.
func NewInventory() *Inventory {
	inv := &Inventory{
		stateBytes:   make(map[string]float64, len(InventoryKinds)),
		stateObjects: make(map[string]float64, len(InventoryKinds)),
	}
	for _, kind := range InventoryKinds {
		inv.stateBytes[kind] = 0
		inv.stateObjects[kind] = 0
	}
	return inv
}

// RecordState stores a complete state-directory walk. A failed walk increments
// errors and leaves the previous gauges unchanged.
func (inv *Inventory) RecordState(bytes, objects map[string]int64, err error, now time.Time) {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	if err != nil {
		inv.stateErrors++
		return
	}
	for _, kind := range InventoryKinds {
		inv.stateBytes[kind] = float64(bytes[kind])
		inv.stateObjects[kind] = float64(objects[kind])
	}
	if !now.IsZero() {
		inv.stateLastSuccess = float64(now.UnixNano()) / 1e9
	}
}

// RecordCatalog stores current-snapshot published size. Missing tables leave
// gauges unchanged and do not advance last-success. Unexpected errors increment
// catalog_inventory_errors_total only.
func (inv *Inventory) RecordCatalog(bytes, objects int64, present bool, err error, now time.Time) {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	if err != nil {
		inv.catalogErrors++
		return
	}
	if !present {
		return
	}
	inv.catalogBytes = float64(bytes)
	inv.catalogObjects = float64(objects)
	if !now.IsZero() {
		inv.catalogSuccess = float64(now.UnixNano()) / 1e9
	}
}

// Samples returns the cached inventory gauges. Scrape must not recompute them.
func (inv *Inventory) Samples() Snapshot {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	samples := make(Snapshot, 0, len(InventoryKinds)*2+6)
	for _, kind := range InventoryKinds {
		samples = append(samples,
			Gauge("state_directory_bytes", inv.stateBytes[kind], "kind", kind),
			Gauge("state_directory_objects", inv.stateObjects[kind], "kind", kind),
		)
	}
	stateErrors := Gauge("state_directory_errors_total", inv.stateErrors)
	stateErrors.Counter = true
	catalogErrors := Gauge("catalog_inventory_errors_total", inv.catalogErrors)
	catalogErrors.Counter = true
	return append(samples,
		Gauge("state_directory_last_success_timestamp_seconds", inv.stateLastSuccess),
		stateErrors,
		Gauge("catalog_inventory_bytes", inv.catalogBytes),
		Gauge("catalog_inventory_objects", inv.catalogObjects),
		Gauge("catalog_inventory_last_success_timestamp_seconds", inv.catalogSuccess),
		catalogErrors,
	)
}
