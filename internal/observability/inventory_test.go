package observability

import (
	"errors"
	"testing"
	"time"
)

func TestInventorySamplesStartAtZero(t *testing.T) {
	inv := NewInventory()
	got := map[string]int{}
	for _, sample := range inv.Samples() {
		got[sample.Name]++
		if sample.Value != 0 {
			t.Fatalf("%s: want 0, got %v", sample.Name, sample.Value)
		}
	}
	want := map[string]int{
		"state_directory_bytes":                            4,
		"state_directory_objects":                          4,
		"state_directory_last_success_timestamp_seconds":   1,
		"state_directory_errors_total":                     1,
		"catalog_inventory_bytes":                          1,
		"catalog_inventory_objects":                        1,
		"catalog_inventory_last_success_timestamp_seconds": 1,
		"catalog_inventory_errors_total":                   1,
	}
	for name, n := range want {
		if got[name] != n {
			t.Errorf("%s: got %d want %d", name, got[name], n)
		}
	}
}

func TestInventoryRecordsSuccessAndErrors(t *testing.T) {
	inv := NewInventory()
	now := time.Unix(1_700_000_000, 0)
	inv.RecordState(map[string]int64{"staging": 10, "journal": 2}, map[string]int64{"staging": 3, "journal": 1}, nil, now)
	inv.RecordCatalog(4096, 7, true, nil, now)
	samples := map[string]float64{}
	kinds := map[string][2]float64{}
	for _, sample := range inv.Samples() {
		if sample.Name == "state_directory_bytes" || sample.Name == "state_directory_objects" {
			idx := 0
			if sample.Name == "state_directory_objects" {
				idx = 1
			}
			pair := kinds[sample.Values[0]]
			pair[idx] = sample.Value
			kinds[sample.Values[0]] = pair
			continue
		}
		samples[sample.Name] = sample.Value
	}
	if kinds["staging"] != [2]float64{10, 3} || kinds["journal"] != [2]float64{2, 1} || kinds["catalog"] != [2]float64{0, 0} {
		t.Fatal(kinds)
	}
	if samples["catalog_inventory_bytes"] != 4096 || samples["catalog_inventory_objects"] != 7 {
		t.Fatal(samples)
	}
	if samples["state_directory_last_success_timestamp_seconds"] == 0 || samples["catalog_inventory_last_success_timestamp_seconds"] == 0 {
		t.Fatal(samples)
	}

	inv.RecordState(nil, nil, errors.New("walk failed"), now)
	inv.RecordCatalog(1, 1, true, errors.New("load failed"), now)
	inv.RecordCatalog(99, 9, false, nil, now)
	after := map[string]float64{}
	for _, sample := range inv.Samples() {
		if len(sample.Labels) == 0 {
			after[sample.Name] = sample.Value
		}
	}
	if after["state_directory_errors_total"] != 1 || after["catalog_inventory_errors_total"] != 1 {
		t.Fatal(after)
	}
	if after["catalog_inventory_bytes"] != 4096 {
		t.Fatal("missing table or error must not replace last success", after)
	}
}
